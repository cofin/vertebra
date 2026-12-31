"""JSON Schema 2020-12 builder, ToolSpec, and tool descriptor for agentic harnesses.

This module provides msgspec-backed schema derivation (`typing.get_type_hints` ->
`msgspec.defstruct` -> `msgspec.json.schema_components`) for functions and methods,
immutable `ToolSpec` and `ToolAnnotations` structs, and `msgspec.convert` argument coercion.
"""

import copy
import inspect
import logging
import re
import types
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Mapping, Sequence
from contextlib import AbstractContextManager, nullcontext, suppress
from functools import partial
from typing import TYPE_CHECKING, Annotated, Any, Literal, Union, cast, get_args, get_origin, get_type_hints
from urllib.parse import unquote, urlsplit

import msgspec

from vertebra.agent.core.context import AgentContext
from vertebra.agent.core.guards import (
    BudgetExceededError,
    PermissionDeniedError,
    RateLimitExceededError,
)
from vertebra.agent.core.guards import authorize as authorize_guards
from vertebra.agent.core.validation import require_positive_finite, require_positive_int
from vertebra.di import Dependency
from vertebra.di.core import extract_dependency_marker
from vertebra.typing import FrozenBaseStruct
from vertebra.utils.concurrency import CapacityLimiter, TaskGroup, run_sync
from vertebra.utils.serializers import schema_components

try:
    from vertebra import _vertebra

    _NativeSchemaDigestCache = getattr(_vertebra, "SchemaDigestCache", None)
except ImportError:
    _NativeSchemaDigestCache = None

__all__ = [
    "DEFAULT_TOOL_EXPOSURE",
    "STRIP_TYPE_NAMES",
    "ConfirmationPredicate",
    "IconDescriptor",
    "SchemaBuilder",
    "SchemaDigestCache",
    "Tool",
    "ToolAnnotations",
    "ToolArgumentError",
    "ToolCall",
    "ToolExposure",
    "ToolResult",
    "ToolSpec",
    "ToolTaskSupport",
    "coerce_icons",
    "execute_tool_calls",
    "extract_a2ui_resource_uris",
    "extract_ui_resource_uris",
    "is_app_only_tool",
    "strip_docstring_sections",
    "tool",
    "validate_tool_descriptions",
]


type ToolExposure = Literal["mcp", "webmcp", "a2a"]
type ToolTaskSupport = Literal["forbidden", "optional", "required"]
type ConfirmationPredicate = Callable[..., bool | Awaitable[bool]]

TASK_SUPPORT_VALUES: frozenset[str] = frozenset({"forbidden", "optional", "required"})
DEFAULT_TOOL_EXPOSURE: frozenset[ToolExposure] = frozenset({"mcp", "a2a"})
STRIP_TYPE_NAMES: frozenset[str] = frozenset(
    {
        "AgentContext",
        "MCPContext",
        "Request",
        "ASGIConnection",
        "FromDishka",
        "State",
        "DIRegistry",
        "DIContext",
    }
)


class IconDescriptor(FrozenBaseStruct, frozen=True, cache_hash=True):
    """Protocol-agnostic icon metadata descriptor for tools, resources, templates, and prompts."""

    src: str
    """Icon source URL or data URI."""
    mimeType: str | None = None
    """Optional IANA media type of the icon asset."""
    sizes: tuple[str, ...] = ()
    """Optional size specifications such as ``("32x32", "any")``."""

    def to_mcp_dict(self) -> dict[str, Any]:
        """Serialize this icon into its wire MCP dictionary representation."""
        out: dict[str, Any] = {"src": self.src}
        if self.mimeType is not None:
            out["mimeType"] = self.mimeType
        if self.sizes:
            out["sizes"] = list(self.sizes)
        return out


def coerce_icons(icons: Sequence[IconDescriptor | Mapping[str, Any]] | None) -> tuple[IconDescriptor, ...]:
    """Normalize a sequence of ``IconDescriptor`` objects or mappings into a canonical tuple."""
    if not icons:
        return ()
    resolved: list[IconDescriptor] = []
    for raw_item in icons:
        item: Any = raw_item
        if isinstance(item, IconDescriptor):
            resolved.append(item)
        elif isinstance(item, Mapping):
            src = item.get("src")
            if not isinstance(src, str) or not src:
                raise ValueError("IconDescriptor mapping requires a non-empty 'src' string")
            raw_mime = item.get("mimeType")
            mime = str(raw_mime) if raw_mime is not None else None
            raw_sizes = item.get("sizes") or ()
            sizes = (raw_sizes,) if isinstance(raw_sizes, str) else tuple(str(sz) for sz in raw_sizes)
            resolved.append(IconDescriptor(src=src, mimeType=mime, sizes=sizes))
        else:
            raise TypeError(f"Expected IconDescriptor or Mapping, got {type(item).__name__}")
    return tuple(resolved)


def strip_docstring_sections(docstring: str | None) -> str:
    """Return docstring summary and body prose with Google, NumPy, and Sphinx sections stripped."""
    if not docstring:
        return ""
    cleaned = inspect.cleandoc(docstring)
    lines = cleaned.splitlines()
    prose_lines: list[str] = []
    for idx, line in enumerate(lines):
        stripped = line.strip()
        if stripped.lower() in _GOOGLE_HEADER_LOWER:
            break
        if _SPHINX_FIELD_RE.match(stripped):
            break
        if (
            stripped.lower() in _NUMPY_SECTION_TITLES
            and idx + 1 < len(lines)
            and re.match(r"^-{3,}\s*$", lines[idx + 1].strip())
        ):
            break
        prose_lines.append(line)
    return "\n".join(prose_lines).strip()


class ToolAnnotations(FrozenBaseStruct, frozen=True, kw_only=True, cache_hash=True):
    """Semantic behavioral annotations for MCP and WebMCP tools."""

    read_only: bool | None = None
    """Whether the tool only reads state without mutating its environment, or ``None`` when unspecified."""
    destructive: bool | None = None
    """Whether the tool may perform destructive mutations, or ``None`` when unspecified."""
    idempotent: bool | None = None
    """Whether repeated calls with identical arguments have no additional effect, or ``None`` when unspecified."""
    open_world: bool | None = None
    """Whether the tool interacts with external systems beyond the local runtime, or ``None`` when unspecified."""
    consequential: bool = False
    """Whether the tool carries high-impact side effects requiring user confirmation."""

    @classmethod
    def from_value(
        cls,
        raw: "ToolAnnotations | Mapping[str, Any] | None" = None,
        *,
        requires_confirmation: bool = False,
    ) -> "ToolAnnotations":
        """Construct normalized `ToolAnnotations` from a mapping or existing instance."""
        if isinstance(raw, ToolAnnotations):
            if requires_confirmation and not raw.consequential:
                return msgspec.structs.replace(raw, consequential=True)
            return raw
        if not isinstance(raw, Mapping):
            return cls(consequential=bool(requires_confirmation))
        read_only = cls._coerce_optional_bool(raw, "read_only", "readOnlyHint")
        destructive = cls._coerce_optional_bool(raw, "destructive", "destructiveHint")
        idempotent = cls._coerce_optional_bool(raw, "idempotent", "idempotentHint")
        open_world = cls._coerce_optional_bool(raw, "open_world", "openWorldHint", "untrustedContentHint")
        consequential = bool(raw.get("consequential", raw.get("consequentialHint", False)) or requires_confirmation)
        return cls(
            read_only=read_only,
            destructive=destructive,
            idempotent=idempotent,
            open_world=open_world,
            consequential=consequential,
        )

    def to_mcp_dict(self) -> dict[str, bool]:
        """Project specified annotations into MCP 2026-07-28 camelCase hint keys."""
        out: dict[str, bool] = {}
        if self.read_only is not None:
            out["readOnlyHint"] = self.read_only
        if self.destructive is not None:
            out["destructiveHint"] = self.destructive
        if self.idempotent is not None:
            out["idempotentHint"] = self.idempotent
        if self.open_world is not None:
            out["openWorldHint"] = self.open_world
        if self.consequential:
            out["consequentialHint"] = True
        return out

    def to_webmcp_dict(self, *, requires_confirmation: bool = False) -> dict[str, bool]:
        """Project annotations into browser WebMCP hint keys."""
        out = self.to_mcp_dict()
        if requires_confirmation or self.consequential:
            out["consequentialHint"] = True
        return out

    @staticmethod
    def _coerce_optional_bool(raw: Mapping[str, Any], *keys: str) -> bool | None:
        for key in keys:
            if key in raw:
                val = raw[key]
                return None if val is None else bool(val)
        return None


class ToolSpec(FrozenBaseStruct, frozen=True, kw_only=True):
    """Canonical immutable tool specification shared across MCP, WebMCP, and A2A."""

    name: str
    """Unique identifier of the tool."""
    title: str = ""
    """Human-readable display title for the tool."""
    description: str = ""
    """Summary explaining what the tool does and when to invoke it."""
    input_schema: dict[str, Any] = msgspec.field(default_factory=dict)
    """JSON Schema 2020-12 object schema describing tool input parameters."""
    output_schema: dict[str, Any] | None = None
    """Optional JSON Schema 2020-12 schema describing structured tool output."""
    annotations: ToolAnnotations = msgspec.field(default_factory=ToolAnnotations)
    """Semantic behavioral hints for MCP and WebMCP clients."""
    exposure: frozenset[ToolExposure] = msgspec.field(default_factory=lambda: DEFAULT_TOOL_EXPOSURE)
    """Protocol surfaces where this tool is advertised (`"mcp"`, `"webmcp"`, `"a2a"`)."""
    requires_confirmation: bool = False
    """Whether invoking this tool requires an approved human confirmation ticket."""
    skip_summarization: bool = False
    """Whether runtime execution returns this tool's output directly without a follow-up model turn."""
    guards: tuple[Any, ...] = ()
    """Ordered sequence of authorization guards enforced before tool execution."""
    timeout_seconds: float | None = None
    """Optional execution timeout in seconds."""
    icons: tuple[IconDescriptor, ...] = ()
    """Optional icons advertised alongside this tool descriptor."""
    meta: dict[str, Any] | None = None
    """Optional MCP extension ``_meta`` payload attached to this tool descriptor."""
    task_support: ToolTaskSupport | None = None
    """Optional MCP 2025-11-25 task-support mode (`"forbidden"`, `"optional"`, or `"required"`)."""

    def __post_init__(self) -> None:
        if self.timeout_seconds is not None:
            require_positive_finite(self.timeout_seconds, "ToolSpec.timeout_seconds")
        if self.task_support is not None and self.task_support not in TASK_SUPPORT_VALUES:
            msg = f"Invalid ToolSpec.task_support {self.task_support!r}; expected one of {sorted(TASK_SUPPORT_VALUES)}"
            raise ValueError(msg)


def extract_ui_resource_uris(meta: Mapping[str, Any] | None) -> tuple[Any, ...]:
    """Extract declared UI resource URIs from ``meta['ui']['resourceUri']`` and flat ``meta['ui/resourceUri']``."""
    if not isinstance(meta, Mapping):
        return ()
    uris: list[Any] = []
    ui_meta = meta.get("ui")
    if isinstance(ui_meta, Mapping) and ui_meta.get("resourceUri") is not None:
        uris.append(ui_meta["resourceUri"])
    if meta.get("ui/resourceUri") is not None:
        uris.append(meta["ui/resourceUri"])
    return tuple(uris)


def _validate_a2ui_resource_uri(raw_uri: Any) -> str:
    if not isinstance(raw_uri, str):
        raise ValueError(f"Invalid A2UI resource URI: expected str, got {type(raw_uri).__name__}")
    if not raw_uri.startswith("a2ui://") or raw_uri == "a2ui://":
        raise ValueError(f"Invalid A2UI resource URI {raw_uri!r}; expected 'a2ui://...'")
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in raw_uri):
        raise ValueError(f"Invalid A2UI resource URI {raw_uri!r}; control characters and whitespace are not allowed")
    try:
        parsed = urlsplit(raw_uri)
        _ = parsed.port
    except ValueError as exc:
        raise ValueError(f"Invalid A2UI resource URI {raw_uri!r}") from exc
    if not parsed.netloc and not parsed.path.lstrip("/"):
        raise ValueError(f"Invalid A2UI resource URI {raw_uri!r}; location must be non-empty")
    return raw_uri


def extract_a2ui_resource_uris(meta: Mapping[str, Any] | msgspec.Struct | None) -> tuple[str, ...]:
    """Extract and validate ordered unique ``a2ui://`` resource URIs from tool metadata."""
    if meta is None:
        return ()
    coerced: Any = msgspec.to_builtins(meta) if isinstance(meta, msgspec.Struct) else meta
    if not isinstance(coerced, Mapping):
        return ()

    uris: list[str] = []
    ext_payload = coerced.get("org.a2ui/ui")
    if isinstance(ext_payload, msgspec.Struct):
        ext_payload = msgspec.to_builtins(ext_payload)
    if ext_payload is not None:
        if isinstance(ext_payload, str):
            uris.append(_validate_a2ui_resource_uri(ext_payload))
        elif isinstance(ext_payload, Mapping):
            uris.extend(
                _validate_a2ui_resource_uri(ext_payload[key])
                for key in ("resourceUri", "uri", "surfaceUri")
                if ext_payload.get(key) is not None
            )
            if "resourceUris" in ext_payload and ext_payload["resourceUris"] is not None:
                extra_uris = ext_payload["resourceUris"]
                if not isinstance(extra_uris, (list, tuple)):
                    raise ValueError("A2UI resourceUris must be a list of 'a2ui://...' URIs")
                uris.extend(_validate_a2ui_resource_uri(item) for item in extra_uris)
        else:
            raise ValueError("Invalid org.a2ui/ui metadata payload")

    uris.extend(
        _validate_a2ui_resource_uri(coerced[flat_key])
        for flat_key in ("org.a2ui/resourceUri", "a2ui/resourceUri")
        if coerced.get(flat_key) is not None
    )

    return tuple(dict.fromkeys(uris))


def is_app_only_tool(spec: ToolSpec) -> bool:
    """Return True when tool metadata marks SEP-1865 visibility strictly ``['app']``."""
    if not isinstance(spec.meta, Mapping):
        return False
    ui_meta = spec.meta.get("ui")
    if not isinstance(ui_meta, Mapping):
        return False
    visibility = ui_meta.get("visibility")
    if not isinstance(visibility, Sequence) or isinstance(visibility, (str, bytes)):
        return False
    return [str(v) for v in visibility] == ["app"]


class ToolCall(msgspec.Struct, frozen=True, kw_only=True):
    """Tool execution request from a model or caller."""

    id: str
    """Unique correlation identifier for this tool invocation."""
    name: str
    """Registered tool name to execute."""
    arguments: dict[str, Any] = msgspec.field(default_factory=dict)
    """Input argument dictionary validated against the tool's JSON Schema."""


class ToolResult(msgspec.Struct, frozen=True, kw_only=True):
    """Normalized result of a tool execution."""

    call_id: str
    """Correlation identifier matching the originating `ToolCall.id`."""
    name: str
    """Executed tool name."""
    output: Any = None
    """Return value produced by the tool callable when `is_error` is `False`."""
    error: str | None = None
    """Error message string when tool execution failed (`is_error` is `True`)."""
    is_error: bool = False
    """Whether the tool invocation raised an exception or failed validation."""
    skip_summarization: bool = False
    """Whether the runtime should skip a follow-up model summarization step."""


class ToolArgumentError(Exception):
    """Raised when an argument provided to a tool fails schema validation."""

    def __init__(
        self,
        param_name: str,
        message: str,
        pointer: str = "",
    ) -> None:
        super().__init__(f"Validation failed for argument '{param_name}': {message}")
        self.param_name = param_name
        self.message = message
        self.pointer = pointer or f"/{param_name}"


class SchemaBuilder:
    """Derives JSON Schema 2020-12 schemas from Python type hints via msgspec."""

    def __init__(self) -> None:
        self._defs: dict[str, Any] = {}

    @property
    def defs(self) -> dict[str, Any]:
        """Return collected schema definition components."""
        return dict(self._defs)

    @staticmethod
    def is_stripped_annotation(ann: Any, strip_names: set[str] | frozenset[str] = STRIP_TYPE_NAMES) -> bool:
        """Return whether a parameter annotation represents a framework-injected dependency."""
        if getattr(ann, "__name__", "") in strip_names:
            return True
        if isinstance(ann, str):
            stripped_str = ann.replace(" ", "")
            for name in strip_names:
                if stripped_str in (name, f"{name}|None", f"None|{name}", f"Optional[{name}]"):
                    return True
        _, dep_marker, _ = extract_dependency_marker(ann)
        if dep_marker is not None:
            return True
        origin = get_origin(ann)
        if origin is Annotated:
            ann_args = get_args(ann)
            if ann_args and SchemaBuilder.is_stripped_annotation(ann_args[0], strip_names):
                return True
            return any(
                hasattr(meta, "dependency")
                or isinstance(meta, Dependency)
                or (isinstance(meta, type) and issubclass(meta, Dependency))
                for meta in ann_args[1:]
            )
        if origin is types.UnionType or origin is Union:
            non_none = [arg for arg in get_args(ann) if arg is not types.NoneType]
            return bool(non_none) and all(SchemaBuilder.is_stripped_annotation(arg, strip_names) for arg in non_none)
        return False

    @staticmethod
    def resolve_callable_hints(fn: Callable[..., Any], *, signature: inspect.Signature | None = None) -> dict[str, Any]:
        """Resolve callable annotations while preserving metadata and unresolved forward references."""
        target: Any = inspect.unwrap(fn)
        if isinstance(target, partial):
            target = inspect.unwrap(target.func)
        if not inspect.isroutine(target) and not inspect.isclass(target):
            target = inspect.unwrap(target.__call__)
        globalns: dict[str, Any] = dict(getattr(target, "__globals__", {}) or {})
        globalns.setdefault("Annotated", Annotated)
        globalns.setdefault("Literal", Literal)
        globalns.setdefault("Union", Union)
        globalns.setdefault("Any", Any)
        globalns.setdefault("msgspec", msgspec)
        localns: dict[str, Any] = {}
        with suppress(TypeError, ValueError):
            localns.update(inspect.getclosurevars(target).nonlocals)
        try:
            hints = dict(get_type_hints(target, globalns=globalns, localns=localns, include_extras=True))
        except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
            caller_locals: dict[str, Any] = {}
            frame = inspect.currentframe()
            try:
                caller = frame.f_back if frame is not None else None
                depth = 0
                frames: list[Any] = []
                while caller is not None and depth < 16:
                    if caller.f_code.co_filename != __file__:
                        frames.append(caller)
                    caller = caller.f_back
                    depth += 1
                for caller_frame in reversed(frames):
                    caller_locals.update(caller_frame.f_locals)
            finally:
                del frame
            merged_localns = {**caller_locals, **localns}
            hints = {}
            for name, annotation in inspect.get_annotations(target).items():
                single = types.SimpleNamespace(__annotations__={name: annotation})
                with suppress(NameError, TypeError, AttributeError, ValueError, SyntaxError):
                    hints.update(get_type_hints(single, globalns=globalns, localns=merged_localns, include_extras=True))
        sig = signature if signature is not None else inspect.signature(fn)
        for param_name, param in sig.parameters.items():
            if param_name not in hints and param.annotation is not inspect.Parameter.empty:
                hints[param_name] = param.annotation
        if "return" not in hints and sig.return_annotation is not inspect.Signature.empty:
            hints["return"] = sig.return_annotation
        return hints

    @classmethod
    def resolve_parameter_hints(
        cls,
        fn: Callable[..., Any],
        *,
        strip_types: Sequence[type | str] = (),
    ) -> dict[str, Any]:
        """Return resolved parameter annotations for non-stripped callable parameters."""
        sig = inspect.signature(fn)
        hints = cls.resolve_callable_hints(fn, signature=sig)
        return cls._parameter_hints(sig, hints, strip_types)

    def build_callable_schema(
        self,
        fn: Callable[..., Any],
        *,
        strip_types: Sequence[type | str] = (),
    ) -> dict[str, Any]:
        """Derive an input JSON Schema for a callable via msgspec.defstruct and schema_components."""
        sig = inspect.signature(fn)
        hints = self.resolve_callable_hints(fn, signature=sig)
        return self._input_schema(fn, sig, hints, strip_types)

    def build_output_schema(self, fn: Callable[..., Any]) -> dict[str, Any] | None:
        """Derive an output JSON Schema for a callable's return annotation via schema_components."""
        hints = self.resolve_callable_hints(fn)
        return self._output_schema(hints.get("return", inspect.Signature.empty))

    def _input_schema(
        self,
        fn: Callable[..., Any],
        sig: inspect.Signature,
        hints: Mapping[str, Any],
        strip_types: Sequence[type | str] = (),
    ) -> dict[str, Any]:
        """Build the input schema from the same annotations used for dependency injection."""
        strip_names = self._build_strip_names(strip_types)

        fields: list[tuple[str, Any] | tuple[str, Any, Any]] = []
        defaults_to_attach: dict[str, Any] = {}
        elicited_params: set[str] = set()

        for param_name, param in sig.parameters.items():
            if param_name in ("self", "cls"):
                continue
            if param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
                continue
            if hasattr(param.default, "dependency"):
                continue

            ann = hints.get(param_name, param.annotation)
            if self.is_stripped_annotation(ann, strip_names):
                continue

            if self._has_elicit_marker(ann):
                elicited_params.add(param_name)

            normalized_ann = self._normalize_annotated(ann)
            field_type = (
                Any if normalized_ann is inspect.Parameter.empty or isinstance(normalized_ann, str) else normalized_ann
            )

            if param.default is inspect.Parameter.empty:
                fields.append((param_name, field_type))
            else:
                default_val = param.default
                if isinstance(default_val, (str, int, float, bool, list, dict)) or default_val is None:
                    defaults_to_attach[param_name] = default_val
                if isinstance(default_val, (list, dict, set)):
                    fields.append(
                        (
                            param_name,
                            field_type,
                            msgspec.field(default_factory=self._make_default_factory(default_val)),
                        )
                    )
                else:
                    fields.append((param_name, field_type, default_val))

        struct_name = f"_{getattr(fn, '__name__', 'Tool').lstrip('_') or 'Tool'}Input"
        param_struct = msgspec.defstruct(struct_name, fields, kw_only=True)
        (_,), component_defs = schema_components(
            (param_struct,),
            schema_hook=self._fallback_schema_hook,
        )
        root_def = dict(component_defs.pop(struct_name, {}))
        self._defs.update(component_defs)

        properties: dict[str, Any] = {
            prop_name: dict(prop_schema) for prop_name, prop_schema in (root_def.get("properties") or {}).items()
        }
        for param_name, default_val in defaults_to_attach.items():
            if param_name in properties and "default" not in properties[param_name]:
                properties[param_name]["default"] = default_val

        required = [name for name in (root_def.get("required") or []) if name not in elicited_params]
        schema: dict[str, Any] = {
            "type": "object",
            "properties": properties,
        }
        if required:
            schema["required"] = required
        if self._defs:
            schema["$defs"] = dict(self._defs)
        return schema

    def _output_schema(self, return_ann: Any) -> dict[str, Any] | None:
        """Build a JSON Schema when the return annotation is available."""
        return_ann = self._unwrap_awaitable_return(return_ann)
        if return_ann in (inspect.Signature.empty, None, types.NoneType, Any) or isinstance(return_ann, str):
            return None
        normalized = self._normalize_annotated(return_ann)
        try:
            (root_schema,), component_defs = schema_components(
                (normalized,),
                schema_hook=self._fallback_schema_hook,
            )
        except (TypeError, ValueError, AttributeError, msgspec.EncodeError, RecursionError):
            return None

        schema_dict = dict(root_schema)
        ref = schema_dict.get("$ref")
        if isinstance(ref, str) and ref.startswith("#/$defs/"):
            ref_name = ref.removeprefix("#/$defs/")
            if ref_name in component_defs:
                target_def = dict(component_defs.pop(ref_name))
                if component_defs:
                    target_def["$defs"] = dict(component_defs)
                return target_def
        if component_defs:
            schema_dict["$defs"] = dict(component_defs)
        return schema_dict

    @classmethod
    def _parameter_hints(
        cls, sig: inspect.Signature, hints: Mapping[str, Any], strip_types: Sequence[type | str] = ()
    ) -> dict[str, Any]:
        """Select public tool parameters from a resolved signature."""
        strip_names = cls._build_strip_names(strip_types)
        resolved: dict[str, Any] = {}
        for param_name, param in sig.parameters.items():
            if param_name in ("self", "cls"):
                continue
            if param.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
                continue
            if hasattr(param.default, "dependency"):
                continue
            ann = hints.get(param_name, param.annotation)
            if cls.is_stripped_annotation(ann, strip_names):
                continue
            resolved[param_name] = cls._normalize_annotated(ann)
        return resolved

    @staticmethod
    def _has_elicit_marker(ann: Any) -> bool:
        """Return whether ``ann`` carries a declarative MCP ``Elicit`` metadata marker."""
        if get_origin(ann) is not Annotated:
            return False
        return any(getattr(meta, "_is_mcp_elicit_marker", False) for meta in get_args(ann)[1:])

    @staticmethod
    def _is_mcp_context_annotation(ann: Any) -> bool:
        """Return whether ``ann`` declares an ``MCPContext`` parameter annotation."""
        if getattr(ann, "__name__", "") == "MCPContext":
            return True
        if isinstance(ann, str):
            stripped_str = ann.replace(" ", "")
            return stripped_str in ("MCPContext", "MCPContext|None", "None|MCPContext", "Optional[MCPContext]")
        origin = get_origin(ann)
        if origin is Annotated:
            ann_args = get_args(ann)
            return bool(ann_args) and SchemaBuilder._is_mcp_context_annotation(ann_args[0])
        if origin is types.UnionType or origin is Union:
            non_none = [arg for arg in get_args(ann) if arg is not types.NoneType]
            return bool(non_none) and all(SchemaBuilder._is_mcp_context_annotation(arg) for arg in non_none)
        return False

    @staticmethod
    def _is_di_annotation(ann: Any) -> bool:
        """Return whether ``ann`` represents a native Vertebra DI marker or DI container type."""
        if getattr(ann, "__name__", "") in _DI_TYPE_NAMES:
            return True
        if isinstance(ann, str):
            stripped_str = ann.replace(" ", "")
            for name in _DI_TYPE_NAMES:
                if stripped_str in (name, f"{name}|None", f"None|{name}", f"Optional[{name}]"):
                    return True
        _, dep_marker, _ = extract_dependency_marker(ann)
        if dep_marker is not None:
            return True
        origin = get_origin(ann)
        if origin is Annotated:
            ann_args = get_args(ann)
            if ann_args and SchemaBuilder._is_di_annotation(ann_args[0]):
                return True
            return any(
                isinstance(meta, Dependency) or (isinstance(meta, type) and issubclass(meta, Dependency))
                for meta in ann_args[1:]
            )
        if origin is types.UnionType or origin is Union:
            non_none = [arg for arg in get_args(ann) if arg is not types.NoneType]
            return bool(non_none) and all(SchemaBuilder._is_di_annotation(arg) for arg in non_none)
        return False

    @staticmethod
    def _build_strip_names(strip_types: Sequence[type | str]) -> set[str]:
        strip_names = set(STRIP_TYPE_NAMES)
        for st in strip_types:
            if isinstance(st, str):
                strip_names.add(st)
            elif hasattr(st, "__name__"):
                strip_names.add(st.__name__)
        return strip_names

    @classmethod
    def _normalize_annotated(cls, tp: Any) -> Any:
        if tp is inspect.Parameter.empty or tp is Any:
            return tp
        origin = get_origin(tp)
        if origin is Annotated:
            args = get_args(tp)
            base = cls._normalize_annotated(args[0])
            new_meta: list[Any] = []
            for item in args[1:]:
                if isinstance(item, str):
                    new_meta.append(msgspec.Meta(description=item))
                else:
                    new_meta.append(item)
            return Annotated[(base, *new_meta)]
        return tp

    @staticmethod
    def _unwrap_awaitable_return(tp: Any) -> Any:
        origin = get_origin(tp)
        if origin is Coroutine:
            args = get_args(tp)
            return args[2] if len(args) == 3 else Any
        if origin is Awaitable:
            args = get_args(tp)
            return args[0] if args else Any
        return tp

    @staticmethod
    def _make_default_factory(default_val: Any) -> Callable[[], Any]:
        def _factory() -> Any:
            return copy.copy(default_val)

        return _factory

    @staticmethod
    def _fallback_schema_hook(tp: Any) -> dict[str, Any]:
        if isinstance(tp, type) and issubclass(tp, (bytes, bytearray, memoryview)):
            return {"type": "string"}
        name = getattr(tp, "__name__", "Object")
        return {"type": "object", "title": name}


class _ToolParamSpec(msgspec.Struct, frozen=True):
    """Precompiled parameter dispatch metadata for hot-path Tool.call execution."""

    name: str
    kind: Literal["context", "di", "arg"]
    has_default: bool
    default_dep: Callable[[], Any] | None
    annotation: Any
    needs_convert: bool


type _ConfirmationMode = Literal["pos2", "pos1_kw_ctx", "pos1", "kw_both", "kw_args", "kw_ctx", "kw_none"]

_MISSING_DEPENDENCY = object()


def _compile_tool_params(
    sig: inspect.Signature,
    all_hints: Mapping[str, Any],
    param_hints: Mapping[str, Any],
) -> tuple[tuple[_ToolParamSpec, ...], bool]:
    """Precompile signature parameters into a flat dispatch table for ``Tool.call``."""
    specs: list[_ToolParamSpec] = []
    has_var_keyword = False
    for param_name, param in sig.parameters.items():
        if param_name in ("self", "cls"):
            continue
        if param.kind == inspect.Parameter.VAR_KEYWORD:
            has_var_keyword = True
            continue
        if param.kind == inspect.Parameter.VAR_POSITIONAL:
            continue
        ann = all_hints.get(param_name, param.annotation)
        default_dep_obj = getattr(param.default, "dependency", _MISSING_DEPENDENCY)
        has_dep_default = default_dep_obj is not _MISSING_DEPENDENCY
        default_dep = default_dep_obj if callable(default_dep_obj) else None
        has_default = param.default is not inspect.Parameter.empty
        kind: Literal["context", "di", "arg"]
        if param_name not in param_hints:
            if param_name == "context" or (
                not has_dep_default
                and not SchemaBuilder._is_di_annotation(ann)
                and SchemaBuilder.is_stripped_annotation(ann)
            ):
                kind = "context"
            elif SchemaBuilder._is_di_annotation(ann):
                kind = "di"
            else:
                kind = "arg"
        elif param_name == "context":
            kind = "context"
        else:
            kind = "arg"
        needs_convert = kind == "arg" and ann is not inspect.Parameter.empty and ann is not Any
        specs.append(
            _ToolParamSpec(
                name=param_name,
                kind=kind,
                has_default=has_default,
                default_dep=default_dep,
                annotation=ann,
                needs_convert=needs_convert,
            )
        )
    return (tuple(specs), has_var_keyword)


def _compile_confirmation_mode(predicate: ConfirmationPredicate) -> _ConfirmationMode:
    """Inspect a confirmation predicate once and return its call-dispatch mode."""
    try:
        sig = inspect.signature(predicate)
    except (TypeError, ValueError):
        return "pos1"
    positional = [
        param
        for param in sig.parameters.values()
        if param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    has_varargs = any(param.kind is inspect.Parameter.VAR_POSITIONAL for param in sig.parameters.values())
    kw_only = {param.name for param in sig.parameters.values() if param.kind is inspect.Parameter.KEYWORD_ONLY}
    if has_varargs or len(positional) >= 2:
        return "pos2"
    if len(positional) == 1:
        return "pos1_kw_ctx" if "context" in kw_only else "pos1"
    has_args_kw = "arguments" in kw_only
    has_ctx_kw = "context" in kw_only
    if has_args_kw and has_ctx_kw:
        return "kw_both"
    if has_args_kw:
        return "kw_args"
    if has_ctx_kw:
        return "kw_ctx"
    return "kw_none"


def _dispatch_confirmation_predicate(
    predicate: ConfirmationPredicate,
    mode: _ConfirmationMode,
    arguments: dict[str, Any],
    context: Any,
) -> Any:
    """Invoke ``predicate`` using its precompiled arity ``mode``."""
    if mode == "pos2":
        return predicate(arguments, context)
    if mode == "pos1":
        return predicate(arguments)
    if mode == "pos1_kw_ctx":
        return predicate(arguments, context=context)
    if mode == "kw_both":
        return predicate(arguments=arguments, context=context)
    if mode == "kw_args":
        return predicate(arguments=arguments)
    if mode == "kw_ctx":
        return predicate(context=context)
    return predicate()


class Tool:
    """Method and function descriptor encapsulating callable logic and a frozen ToolSpec."""

    def __init__(
        self,
        fn: Callable[..., Any],
        *,
        name: str | None = None,
        title: str | None = None,
        description: str | None = None,
        input_schema: dict[str, Any] | None = None,
        output_schema: dict[str, Any] | None = None,
        requires_confirmation: bool | ConfirmationPredicate = False,
        confirmation_predicate: ConfirmationPredicate | None = None,
        skip_summarization: bool = False,
        timeout_seconds: float | None = None,
        webmcp: bool | None = None,
        exposure: Iterable[ToolExposure] | None = None,
        annotations: ToolAnnotations | Mapping[str, Any] | None = None,
        guards: Sequence[Any] = (),
        icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
        meta: Mapping[str, Any] | None = None,
        task_support: ToolTaskSupport | None = None,
        sync_to_thread: bool = False,
        spec: ToolSpec | None = None,
        instance: Any = None,
    ) -> None:
        meta_attr = getattr(fn, "_mcp_tool_meta", None)
        meta_dict = meta_attr if isinstance(meta_attr, dict) else {}
        self.fn = fn
        self._instance = instance
        self._sync_to_thread = bool(sync_to_thread)
        self._is_async = _is_async_callable(fn)
        self._signature = inspect.signature(fn)
        self._all_hints = types.MappingProxyType(SchemaBuilder.resolve_callable_hints(fn, signature=self._signature))
        self._param_hints = SchemaBuilder._parameter_hints(self._signature, self._all_hints)
        self._injected_params: frozenset[str] = frozenset(
            param_name
            for param_name, param in self._signature.parameters.items()
            if param_name not in ("self", "cls")
            and param.kind not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
            and (param_name == "context" or param_name not in self._param_hints)
        )
        self._expects_mcp_context: bool = any(
            SchemaBuilder._is_mcp_context_annotation(self._all_hints.get(param_name, param.annotation))
            for param_name, param in self._signature.parameters.items()
            if param_name not in ("self", "cls")
        )
        self._cached_elicit_parameters: tuple[Any, ...] | None = None
        self._param_plan, self._has_var_keyword = _compile_tool_params(
            self._signature, self._all_hints, self._param_hints
        )

        if spec is not None:
            resolved_predicate = confirmation_predicate
            if resolved_predicate is None and callable(requires_confirmation):
                resolved_predicate = requires_confirmation
            elif resolved_predicate is None and callable(meta_dict.get("requires_confirmation")):
                resolved_predicate = meta_dict["requires_confirmation"]
            resolved_guards = tuple(guards) if guards else spec.guards
            resolved_spec = (
                msgspec.structs.replace(spec, guards=resolved_guards) if resolved_guards != spec.guards else spec
            )
            if resolved_predicate is not None and not resolved_spec.requires_confirmation:
                resolved_spec = msgspec.structs.replace(
                    resolved_spec,
                    requires_confirmation=True,
                    annotations=ToolAnnotations.from_value(resolved_spec.annotations, requires_confirmation=True),
                )
            if icons is not None:
                resolved_spec = msgspec.structs.replace(resolved_spec, icons=coerce_icons(icons))
            if meta is not None:
                resolved_spec = msgspec.structs.replace(resolved_spec, meta=dict(meta))
            if skip_summarization and not resolved_spec.skip_summarization:
                resolved_spec = msgspec.structs.replace(resolved_spec, skip_summarization=True)
            if task_support is not None:
                resolved_spec = msgspec.structs.replace(resolved_spec, task_support=task_support)
            self.spec = resolved_spec
            self.name = self.spec.name
            self.title = self.spec.title
            self.description = self.spec.description
            self.input_schema = self.spec.input_schema
            self.output_schema = self.spec.output_schema
            self.requires_confirmation = self.spec.requires_confirmation
            self.confirmation_predicate: ConfirmationPredicate | None = resolved_predicate
            self._confirmation_mode: _ConfirmationMode | None = (
                _compile_confirmation_mode(resolved_predicate) if resolved_predicate is not None else None
            )
            self.skip_summarization = self.spec.skip_summarization
            self.timeout_seconds = self.spec.timeout_seconds
            self.exposure = self.spec.exposure
            self.webmcp = "webmcp" in self.spec.exposure
            self.guards = self.spec.guards
            self.icons = self.spec.icons
            self.meta = self.spec.meta
            self.task_support = self.spec.task_support
            raw_ann = annotations if isinstance(annotations, Mapping) else meta_dict.get("annotations")
            self.annotations: dict[str, Any] = (
                dict(raw_ann) if isinstance(raw_ann, Mapping) else self.spec.annotations.to_mcp_dict()
            )
            return

        resolved_name = str(name or meta_dict.get("name") or getattr(fn, "__name__", "tool"))
        resolved_title = str(title if title is not None else (meta_dict.get("title") or ""))
        resolved_description = str(
            description
            if description is not None
            else (meta_dict.get("description") or strip_docstring_sections(inspect.getdoc(fn)))
        )
        resolved_predicate = confirmation_predicate
        meta_confirmation = meta_dict.get("requires_confirmation", False)
        if callable(requires_confirmation):
            resolved_predicate = requires_confirmation
            resolved_confirmation = True
        elif requires_confirmation:
            resolved_confirmation = True
        elif callable(meta_confirmation):
            if resolved_predicate is None:
                resolved_predicate = cast("ConfirmationPredicate", meta_confirmation)
            resolved_confirmation = True
        else:
            resolved_confirmation = bool(meta_confirmation or resolved_predicate is not None)
        resolved_timeout = timeout_seconds if timeout_seconds is not None else meta_dict.get("timeout_seconds")

        raw_exposure = exposure if exposure is not None else meta_dict.get("exposure")
        resolved_webmcp = bool(meta_dict.get("webmcp", False)) if webmcp is None else bool(webmcp)
        if raw_exposure is not None:
            exposure_set: set[ToolExposure] = set()
            for item in raw_exposure:
                if item in {"mcp", "webmcp", "a2a"}:
                    exposure_set.add(item)
            if resolved_webmcp:
                exposure_set.add("webmcp")
            resolved_exposure = frozenset(exposure_set)
        else:
            base_exposure: set[ToolExposure] = set(DEFAULT_TOOL_EXPOSURE)
            if resolved_webmcp:
                base_exposure.add("webmcp")
            resolved_exposure = frozenset(base_exposure)

        raw_annotations = annotations if annotations is not None else meta_dict.get("annotations")
        struct_annotations = ToolAnnotations.from_value(
            raw_annotations,
            requires_confirmation=resolved_confirmation,
        )
        dict_annotations = (
            dict(raw_annotations) if isinstance(raw_annotations, Mapping) else struct_annotations.to_mcp_dict()
        )
        raw_icons = icons if icons is not None else meta_dict.get("icons")
        resolved_icons = coerce_icons(raw_icons)
        raw_meta = meta if meta is not None else meta_dict.get("meta")
        resolved_meta = dict(raw_meta) if isinstance(raw_meta, Mapping) else None

        builder = SchemaBuilder()
        resolved_input_schema = (
            builder._input_schema(fn, self._signature, self._all_hints) if input_schema is None else dict(input_schema)
        )
        resolved_output_schema = (
            builder._output_schema(self._all_hints.get("return", inspect.Signature.empty))
            if output_schema is None and "output_schema" not in meta_dict
            else (output_schema if output_schema is not None else meta_dict.get("output_schema"))
        )
        resolved_guards = tuple(guards or meta_dict.get("guards", ()))
        resolved_skip_summarization = bool(skip_summarization or meta_dict.get("skip_summarization", False))
        resolved_task_support = task_support if task_support is not None else meta_dict.get("task_support")

        self.spec = ToolSpec(
            name=resolved_name,
            title=resolved_title,
            description=resolved_description,
            input_schema=resolved_input_schema,
            output_schema=resolved_output_schema,
            annotations=struct_annotations,
            exposure=resolved_exposure,
            requires_confirmation=resolved_confirmation,
            skip_summarization=resolved_skip_summarization,
            guards=resolved_guards,
            timeout_seconds=resolved_timeout,
            icons=resolved_icons,
            meta=resolved_meta,
            task_support=resolved_task_support,
        )
        self.name = self.spec.name
        self.title = self.spec.title
        self.description = self.spec.description
        self.input_schema = self.spec.input_schema
        self.output_schema = self.spec.output_schema
        self.requires_confirmation = self.spec.requires_confirmation
        self.confirmation_predicate = resolved_predicate
        self._confirmation_mode = (
            _compile_confirmation_mode(resolved_predicate) if resolved_predicate is not None else None
        )
        self.skip_summarization = self.spec.skip_summarization
        self.timeout_seconds = self.spec.timeout_seconds
        self.exposure = self.spec.exposure
        self.webmcp = "webmcp" in self.spec.exposure
        self.annotations = dict_annotations
        self.guards = self.spec.guards
        self.icons = self.spec.icons
        self.meta = self.spec.meta
        self.task_support = self.spec.task_support

    @property
    def signature(self) -> inspect.Signature:
        """Return the callable signature captured at tool registration."""
        return self._signature

    @property
    def resolved_hints(self) -> Mapping[str, Any]:
        """Return the tool's annotations, including injected parameters omitted from the input schema."""
        return self._all_hints

    def __get__(self, instance: Any, owner: Any = None) -> "Tool":
        """Bind tool to an instance when accessed as an attribute on an object."""
        if instance is None:
            return self
        bound = object.__new__(Tool)
        bound.fn = self.fn
        bound._instance = instance
        bound._sync_to_thread = self._sync_to_thread
        bound._is_async = self._is_async
        bound._signature = self._signature
        bound._all_hints = self._all_hints
        bound._param_hints = self._param_hints
        bound._injected_params = self._injected_params
        bound._expects_mcp_context = self._expects_mcp_context
        bound._cached_elicit_parameters = self._cached_elicit_parameters
        bound._param_plan = self._param_plan
        bound._has_var_keyword = self._has_var_keyword
        bound.spec = self.spec
        bound.name = self.name
        bound.title = self.title
        bound.description = self.description
        bound.input_schema = self.input_schema
        bound.output_schema = self.output_schema
        bound.requires_confirmation = self.requires_confirmation
        bound.confirmation_predicate = self.confirmation_predicate
        bound._confirmation_mode = self._confirmation_mode
        bound.skip_summarization = self.skip_summarization
        bound.timeout_seconds = self.timeout_seconds
        bound.exposure = self.exposure
        bound.webmcp = self.webmcp
        bound.annotations = self.annotations
        bound.guards = self.guards
        bound.icons = self.icons
        bound.meta = self.meta
        bound.task_support = self.task_support
        return bound

    async def should_confirm(
        self,
        arguments: dict[str, Any],
        context: Any = None,
    ) -> bool:
        """Evaluate whether invoking this tool with ``arguments`` and ``context`` requires confirmation.

        When a confirmation predicate is configured, the predicate alone decides and receives
        the raw tool ``arguments`` mapping before default values are applied (so omitted
        optional parameters are absent from ``arguments``). The predicate must return a ``bool``.

        Raises:
            TypeError: When a confirmation predicate returns a non-boolean value such as ``None``.
        """
        predicate = self.confirmation_predicate
        if predicate is None:
            return bool(self.requires_confirmation)
        mode = self._confirmation_mode
        if mode is None:
            mode = _compile_confirmation_mode(predicate)
            self._confirmation_mode = mode
        outcome = _dispatch_confirmation_predicate(predicate, mode, arguments, context)
        if inspect.isawaitable(outcome):
            outcome = await outcome
        if not isinstance(outcome, bool):
            msg = f"Confirmation predicate for tool {self.name!r} must return bool, got {type(outcome).__name__}"
            raise TypeError(msg)
        return outcome

    async def authorize(
        self,
        context: AgentContext | None = None,
        *,
        connection: Any = None,
        route_handler: Any = None,
    ) -> None:
        """Execute configured authorization guards against the caller context."""
        if self.guards:
            await authorize_guards(
                context,
                self,
                connection=connection,
                route_handler=route_handler,
            )

    async def call(
        self,
        arguments: dict[str, Any],
        context: Any = None,
        *,
        resolved_dependencies: Mapping[str, Any] | None = None,
    ) -> Any:
        """Bind validated caller arguments and trusted DI values without running guards.

        Args:
            arguments: Untrusted caller-supplied argument mapping.
            context: Optional active execution context injected into context parameters.
            resolved_dependencies: Optional mapping of trusted framework-resolved dependency
                values kept separate from ``arguments``.

        Raises:
            ToolArgumentError: If ``arguments`` collides with an injected DI/context parameter
                or fails schema conversion/required-parameter checks.
        """
        for arg_name in arguments:
            if arg_name in self._injected_params or (
                resolved_dependencies is not None and arg_name in resolved_dependencies
            ):
                raise ToolArgumentError(
                    param_name=arg_name,
                    message=f"Argument '{arg_name}' collides with an injected dependency or context parameter",
                    pointer=f"/{arg_name}",
                )

        call_kwargs: dict[str, Any] = {}

        for param_spec in self._param_plan:
            param_name = param_spec.name
            if resolved_dependencies is not None and param_name in resolved_dependencies:
                call_kwargs[param_name] = resolved_dependencies[param_name]
                continue

            if param_spec.kind == "context":
                if context is not None:
                    call_kwargs[param_name] = context
                continue

            if param_spec.kind == "di":
                if param_spec.has_default:
                    continue
                raise ToolArgumentError(
                    param_name=param_name,
                    message=f"Missing required dependency: {param_name}",
                    pointer=f"/{param_name}",
                )

            if param_name not in arguments:
                if param_spec.default_dep is not None:
                    dep_res = param_spec.default_dep()
                    if inspect.isawaitable(dep_res):
                        dep_res = await dep_res
                    call_kwargs[param_name] = dep_res
                    continue
                if not param_spec.has_default:
                    raise ToolArgumentError(
                        param_name=param_name,
                        message=f"Missing required parameter: {param_name}",
                        pointer=f"/{param_name}",
                    )
                continue

            raw_val = arguments[param_name]
            call_kwargs[param_name] = (
                self._convert_argument(param_name, raw_val, param_spec.annotation)
                if param_spec.needs_convert
                else raw_val
            )

        if self._has_var_keyword:
            if resolved_dependencies is not None:
                for k, v in resolved_dependencies.items():
                    if k not in call_kwargs:
                        call_kwargs[k] = v
            for k, v in arguments.items():
                if k not in call_kwargs:
                    call_kwargs[k] = v

        if self._sync_to_thread and not self._is_async:
            res = await run_sync(self._invoke_sync, call_kwargs)
        else:
            res = self._invoke_sync(call_kwargs)

        if inspect.isawaitable(res):
            return await res
        return res

    async def invoke(
        self,
        arguments: dict[str, Any],
        context: Any = None,
        *,
        resolved_dependencies: Mapping[str, Any] | None = None,
    ) -> Any:
        """Authorize and invoke the tool with validated arguments, context, and trusted DI values."""
        await self.authorize(context)
        return await self.call(arguments, context=context, resolved_dependencies=resolved_dependencies)

    def _invoke_sync(self, call_kwargs: dict[str, Any]) -> Any:
        if self._instance is not None:
            return self.fn(self._instance, **call_kwargs)
        return self.fn(**call_kwargs)

    def _convert_argument(self, param_name: str, value: Any, annotation: Any) -> Any:
        """Convert and validate a single argument against its resolved parameter type hint."""
        if annotation is inspect.Parameter.empty or annotation is Any:
            return value
        if isinstance(annotation, str):
            raise ToolArgumentError(
                param_name=param_name,
                message=f"Unresolved type annotation {annotation!r}",
                pointer=f"/{param_name}",
            )
        try:
            return msgspec.convert(value, annotation)
        except Exception as exc:
            raise ToolArgumentError(
                param_name=param_name,
                message=str(exc),
                pointer=f"/{param_name}",
            ) from exc


def tool(
    name: str | None = None,
    description: str | None = None,
    *,
    title: str | None = None,
    requires_confirmation: bool | ConfirmationPredicate = False,
    skip_summarization: bool = False,
    timeout_seconds: float | None = None,
    webmcp: bool | None = None,
    exposure: Iterable[ToolExposure] | None = None,
    annotations: ToolAnnotations | Mapping[str, Any] | None = None,
    guards: Sequence[Any] = (),
    icons: Sequence[IconDescriptor | Mapping[str, Any]] | None = None,
    meta: Mapping[str, Any] | None = None,
    task_support: ToolTaskSupport | None = None,
    sync_to_thread: bool = False,
) -> Callable[[Callable[..., Any]], Tool]:
    """Decorator converting a function or method into a Tool descriptor."""

    def decorator(fn: Callable[..., Any]) -> Tool:
        return Tool(
            fn,
            name=name,
            title=title,
            description=description,
            requires_confirmation=requires_confirmation,
            skip_summarization=skip_summarization,
            timeout_seconds=timeout_seconds,
            webmcp=webmcp,
            exposure=exposure,
            annotations=annotations,
            guards=guards,
            icons=icons,
            meta=meta,
            task_support=task_support,
            sync_to_thread=sync_to_thread,
        )

    return decorator


async def execute_tool_calls(
    tools: Mapping[str, Tool],
    calls: Sequence[ToolCall],
    *,
    context: Any = None,
    max_concurrency: int = 16,
    span_for_call: Callable[[str, str], AbstractContextManager[Any]] | None = None,
) -> list[ToolResult]:
    """Execute multiple tool calls concurrently and return structured ToolResult items."""
    require_positive_int(max_concurrency, "execute_tool_calls.max_concurrency")
    results: list[ToolResult | None] = [None] * len(calls)
    limiter = CapacityLimiter(max_concurrency)

    async def run_single(index: int, call: ToolCall) -> None:
        target_tool = tools.get(call.name)
        if target_tool is None:
            results[index] = ToolResult(
                call_id=call.id,
                name=call.name,
                error=f"Tool not found: {call.name}",
                is_error=True,
            )
            return

        async with limiter:
            try:
                with span_for_call(call.name, call.id) if span_for_call is not None else nullcontext():
                    output = await target_tool.invoke(call.arguments, context=context)
                results[index] = ToolResult(
                    call_id=call.id,
                    name=call.name,
                    output=output,
                    is_error=False,
                    skip_summarization=target_tool.skip_summarization,
                )
            except (ToolArgumentError, PermissionDeniedError, RateLimitExceededError, BudgetExceededError) as exc:
                results[index] = ToolResult(
                    call_id=call.id,
                    name=call.name,
                    error=str(exc),
                    is_error=True,
                )
            except Exception:
                _LOGGER.exception("Tool '%s' execution failed", call.name)
                results[index] = ToolResult(
                    call_id=call.id,
                    name=call.name,
                    error="Tool execution failed",
                    is_error=True,
                )

    async with TaskGroup() as tg:
        for idx, call in enumerate(calls):
            tg.start_soon(run_single, idx, call)

    return [res for res in results if res is not None]


def validate_tool_descriptions(
    tools: Sequence[Tool | ToolSpec | Mapping[str, Any]],
    *,
    max_tool_description: int = 1000,
    max_schema_description: int = 750,
    max_property_description: int = 300,
    strict: bool = False,
) -> list[str]:
    """Validate description character bounds across tool metadata and nested JSON Schemas.

    Args:
        tools: Sequence of ``Tool``, ``ToolSpec``, or serialized MCP tool mappings.
        max_tool_description: Maximum length for top-level tool descriptions (default ``1000``).
        max_schema_description: Maximum length for root, definition, and combinator schema
            descriptions (default ``750``).
        max_property_description: Maximum length for property, patternProperty, and item
            schema descriptions (default ``300``).
        strict: When True, raise ``ValueError`` if any violation is detected.

    Returns:
        List of human-readable violation strings (empty when all descriptions fit within bounds).

    Raises:
        ValueError: When any limit is non-positive, or when ``strict=True`` and violations exist.
    """
    require_positive_int(max_tool_description, "max_tool_description")
    require_positive_int(max_schema_description, "max_schema_description")
    require_positive_int(max_property_description, "max_property_description")

    violations: list[str] = []
    for entry in tools:
        if isinstance(entry, Tool):
            name = entry.name
            description = entry.description
            input_schema: Any = entry.input_schema
            output_schema: Any = entry.output_schema
        elif isinstance(entry, ToolSpec):
            name = entry.name
            description = entry.description
            input_schema = entry.input_schema
            output_schema = entry.output_schema
        else:
            name = str(entry.get("name", ""))
            raw_desc = entry.get("description", "")
            description = raw_desc if isinstance(raw_desc, str) else ""
            input_schema = entry.get("inputSchema") if "inputSchema" in entry else entry.get("input_schema")
            output_schema = entry.get("outputSchema") if "outputSchema" in entry else entry.get("output_schema")

        if len(description) > max_tool_description:
            violations.append(
                f"Tool {name!r}: description length {len(description)} exceeds limit {max_tool_description}"
            )
        if isinstance(input_schema, Mapping):
            violations.extend(
                _SchemaDescriptionWalker(
                    name,
                    input_schema,
                    max_schema_description=max_schema_description,
                    max_property_description=max_property_description,
                ).walk("inputSchema")
            )
        if isinstance(output_schema, Mapping):
            violations.extend(
                _SchemaDescriptionWalker(
                    name,
                    output_schema,
                    max_schema_description=max_schema_description,
                    max_property_description=max_property_description,
                ).walk("outputSchema")
            )

    if strict and violations:
        raise ValueError("; ".join(violations))
    return violations


_LOGGER = logging.getLogger(__name__)
_DI_TYPE_NAMES: frozenset[str] = frozenset({"DIRegistry", "DIContext"})
_GOOGLE_HEADER_LOWER: frozenset[str] = frozenset(
    {
        "args:",
        "arguments:",
        "params:",
        "parameters:",
        "keyword args:",
        "keyword arguments:",
        "other parameters:",
        "returns:",
        "return:",
        "raises:",
        "yields:",
        "yield:",
        "notes:",
        "note:",
        "examples:",
        "example:",
        "attributes:",
        "references:",
        "see also:",
        "warnings:",
        "warning:",
        "todo:",
        "todos:",
    }
)
_NUMPY_SECTION_TITLES: frozenset[str] = frozenset(
    {
        "parameters",
        "args",
        "arguments",
        "other parameters",
        "returns",
        "yields",
        "raises",
        "attributes",
        "see also",
        "notes",
        "references",
        "examples",
        "warnings",
    }
)
_SPHINX_FIELD_RE: re.Pattern[str] = re.compile(
    r"^:(?:param|parameter|arg|argument|key|keyword|type|vartype|returns|return|rtype|raises|raise|except|exception)\b",
    re.IGNORECASE,
)
_MAX_DESCRIPTION_SCHEMA_DEPTH: int = 64
_MAX_DESCRIPTION_SCHEMA_VISITS: int = 10_000
_SCHEMA_MAP_KEYWORDS: tuple[tuple[str, bool], ...] = (
    ("$defs", False),
    ("definitions", False),
    ("properties", True),
    ("patternProperties", True),
    ("dependentSchemas", False),
)
_SCHEMA_SINGLE_KEYWORDS: tuple[tuple[str, bool], ...] = (
    ("items", True),
    ("additionalProperties", True),
    ("unevaluatedProperties", True),
    ("unevaluatedItems", True),
    ("contains", True),
    ("propertyNames", True),
    ("not", False),
    ("if", False),
    ("then", False),
    ("else", False),
)
_SCHEMA_SEQ_KEYWORDS: tuple[tuple[str, bool], ...] = (
    ("prefixItems", True),
    ("anyOf", False),
    ("oneOf", False),
    ("allOf", False),
)


class _SchemaDescriptionWalker:
    """Recursively validates JSON Schema description lengths with RFC 6901 pointer handling and dedup."""

    __slots__ = ("_max_property", "_max_schema", "_root", "_tool_name", "_violations", "_visited", "_visits")

    def __init__(
        self,
        tool_name: str,
        root: Mapping[str, Any],
        *,
        max_schema_description: int,
        max_property_description: int,
    ) -> None:
        self._tool_name = tool_name
        self._root = root
        self._max_schema = max_schema_description
        self._max_property = max_property_description
        self._visited: set[int] = set()
        self._visits = 0
        self._violations: list[str] = []

    def walk(self, root_label: str) -> list[str]:
        """Traverse the root schema once and return all description bound violations."""
        self._visit(self._root, root_label, is_property=False, depth=0)
        return self._violations

    def _visit(self, node: Any, pointer: str, *, is_property: bool, depth: int) -> None:
        if not isinstance(node, Mapping) or depth > _MAX_DESCRIPTION_SCHEMA_DEPTH:
            return
        self._visits += 1
        if self._visits > _MAX_DESCRIPTION_SCHEMA_VISITS:
            return
        node_id = id(node)
        if node_id in self._visited:
            return
        self._visited.add(node_id)

        desc = node.get("description")
        if isinstance(desc, str):
            limit = self._max_property if is_property else self._max_schema
            if len(desc) > limit:
                self._violations.append(
                    f"Tool {self._tool_name!r} at {pointer}: description length {len(desc)} exceeds limit {limit}"
                )

        ref = node.get("$ref")
        if isinstance(ref, str) and ref.startswith("#/"):
            target = self._resolve_local_pointer(ref)
            if isinstance(target, Mapping):
                self._visit(target, ref, is_property=is_property, depth=depth + 1)

        for keyword, child_is_prop in _SCHEMA_MAP_KEYWORDS:
            mapping = node.get(keyword)
            if isinstance(mapping, Mapping):
                for key, child in mapping.items():
                    if isinstance(key, str):
                        escaped = _escape_json_pointer(key)
                        self._visit(child, f"{pointer}/{keyword}/{escaped}", is_property=child_is_prop, depth=depth + 1)

        for keyword, child_is_prop in _SCHEMA_SINGLE_KEYWORDS:
            child = node.get(keyword)
            if isinstance(child, Mapping):
                self._visit(child, f"{pointer}/{keyword}", is_property=child_is_prop, depth=depth + 1)
            elif keyword == "items" and isinstance(child, Sequence) and not isinstance(child, (str, bytes)):
                for idx, item in enumerate(child):
                    self._visit(item, f"{pointer}/{keyword}/{idx}", is_property=child_is_prop, depth=depth + 1)

        for keyword, child_is_prop in _SCHEMA_SEQ_KEYWORDS:
            seq = node.get(keyword)
            if isinstance(seq, Sequence) and not isinstance(seq, (str, bytes)):
                for idx, item in enumerate(seq):
                    self._visit(item, f"{pointer}/{keyword}/{idx}", is_property=child_is_prop, depth=depth + 1)

    def _resolve_local_pointer(self, ref: str) -> Any:
        current: Any = self._root
        for raw_token in ref[2:].split("/"):
            token = unquote(raw_token).replace("~1", "/").replace("~0", "~")
            if isinstance(current, Mapping):
                if token not in current:
                    return None
                current = current[token]
            elif isinstance(current, Sequence) and not isinstance(current, (str, bytes)):
                if not token.isdigit():
                    return None
                index = int(token)
                if index >= len(current):
                    return None
                current = current[index]
            else:
                return None
        return current


def _is_async_callable(fn: Callable[..., Any]) -> bool:
    """Return True when ``fn`` (or its ``__call__`` method) is a coroutine function."""
    unwrapped = inspect.unwrap(fn)
    if inspect.iscoroutinefunction(unwrapped):
        return True
    if not isinstance(unwrapped, type) and callable(unwrapped):
        return inspect.iscoroutinefunction(inspect.unwrap(type(unwrapped).__call__))
    return False


def _escape_json_pointer(segment: str) -> str:
    """Escape a single segment according to RFC 6901 JSON Pointer rules."""
    return segment.replace("~", "~0").replace("/", "~1")


class _FallbackSchemaDigestCache:
    """Pure-Python SchemaDigestCache used when the native extension is unavailable.

    The combined digest is the 64-bit wrapping sum of one FNV-1a contribution per
    entry, so it is updated on `put` and matches the native cache for any insertion order.
    """

    FNV_OFFSET_BASIS: int = 0xCBF29CE484222325
    FNV_PRIME: int = 0x100000001B3
    MASK64: int = 0xFFFFFFFFFFFFFFFF

    def __init__(self) -> None:
        self._entries: dict[str, tuple[int, str, bytes]] = {}
        self._combined: int = 0
        self._etag: str = '"W/0000000000000000"'

    @classmethod
    def compute_schema_digest(cls, data: bytes) -> int:
        h = cls.FNV_OFFSET_BASIS
        for b in data:
            h ^= b
            h = (h * cls.FNV_PRIME) & cls.MASK64
        return h

    def put(self, key: str, json_bytes: bytes) -> tuple[int, str]:
        digest = self.compute_schema_digest(json_bytes)
        etag = f'"{digest:016x}"'
        previous = self._entries.get(key)
        combined = self._combined + self._contribution(key, digest)
        if previous is not None:
            combined -= self._contribution(key, previous[0])
        self._entries[key] = (digest, etag, json_bytes)
        self._combined = combined & self.MASK64
        self._etag = f'"W/{self._combined:016x}"'
        return digest, etag

    def get_etag(self, key: str) -> str | None:
        entry = self._entries.get(key)
        return entry[1] if entry is not None else None

    def get_bytes(self, key: str) -> bytes | None:
        entry = self._entries.get(key)
        return entry[2] if entry is not None else None

    def combined_etag(self) -> str:
        return self._etag

    @classmethod
    def _contribution(cls, key: str, digest: int) -> int:
        return cls.compute_schema_digest(key.encode("utf-8") + digest.to_bytes(8, "little"))


if TYPE_CHECKING:

    class SchemaDigestCache(_FallbackSchemaDigestCache):
        """Type-checking stub for SchemaDigestCache."""
else:
    SchemaDigestCache = _NativeSchemaDigestCache if _NativeSchemaDigestCache is not None else _FallbackSchemaDigestCache
