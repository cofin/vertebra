"""Litestar v2/v3 parameter markers, @procedure RPC registry, and TypeScript client generator."""

import enum
import functools
import hashlib
import inspect
import json
import threading
import typing
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Callable, Coroutine, Mapping
from typing import Any, ClassVar, Self, cast, overload

import msgspec

from vertebra.build.codegen._emitter import SchemaEmitter
from vertebra.build.codegen._extractor import TypeExtractor
from vertebra.build.codegen._ir import (
    AnnotatedType,
    ArrayType,
    GenericType,
    LiteralType,
    NamedTypeRef,
    ObjectType,
    PrimitiveType,
    RawType,
    StreamType,
    TupleType,
    TypeNode,
    UnionType,
    UnknownType,
)
from vertebra.build.codegen._json_schema import (
    ParameterResolution,
    json_schema_to_type_node,
    resolve_parameter_node,
)
from vertebra.build.codegen.markers import (
    Body,
    BodyKwarg,
    CookieParameter,
    Dependency,
    FromCookie,
    FromHeader,
    FromPath,
    FromQuery,
    HeaderParameter,
    JSONBody,
    KwargDefinition,
    LayerParameters,
    MsgPackBody,
    MultipartBody,
    NamedDependency,
    ParameterKwarg,
    ParameterLocation,
    PathParameter,
    QueryParameter,
    RawBody,
    RequestBody,
    SkipValidation,
    TypeDependency,
    URLEncodedBody,
)
from vertebra.build.codegen.typescript import TypeScriptGenerator
from vertebra.utils.serializers import encode_json

__all__ = (
    "Body",
    "BodyKwarg",
    "CookieParameter",
    "Dependency",
    "FromCookie",
    "FromHeader",
    "FromPath",
    "FromQuery",
    "HeaderParameter",
    "JSONBody",
    "KwargDefinition",
    "LayerParameters",
    "MsgPackBody",
    "MultipartBody",
    "NamedDependency",
    "ParameterKwarg",
    "ParameterLocation",
    "ParameterResolution",
    "PathParameter",
    "ProcedureClientGenerator",
    "ProcedureInfo",
    "ProcedureParam",
    "ProcedureRegistry",
    "QueryParameter",
    "RawBody",
    "RequestBody",
    "SkipValidation",
    "TypeDependency",
    "URLEncodedBody",
    "get_procedure_registry",
    "json_schema_to_type_node",
    "procedure",
    "resolve_parameter_node",
)


class ProcedureParam(msgspec.Struct, frozen=True):
    """Metadata for a single schema-visible parameter on a @procedure function."""

    name: str
    type_node: TypeNode
    resolution: ParameterResolution
    optional: bool = False
    has_default: bool = False
    default: Any = None


class ProcedureInfo(msgspec.Struct, frozen=True):
    """Metadata record for a registered @procedure RPC callable."""

    name: str
    func: Callable[..., Any]
    params: dict[str, ProcedureParam]
    return_type: TypeNode
    is_async: bool
    mcp_enabled: bool = False
    mcp_description: str | None = None
    mcp_hints: dict[str, bool] | None = None
    grpc_enabled: bool = False
    is_stream: bool = False


class ProcedureRegistry:
    """Thread-safe registry of @procedure RPC functions."""

    _instance: "ClassVar[ProcedureRegistry | None]" = None
    _lock: ClassVar[threading.Lock] = threading.Lock()
    _procedures: dict[str, ProcedureInfo]
    _version: int
    _initialized: bool

    def __new__(cls) -> Self:
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    instance = super().__new__(cls)
                    instance._initialized = False
                    cls._instance = instance
        return cast("Self", cls._instance)

    def __init__(self) -> None:
        with self._lock:
            if self._initialized:
                return
            self._procedures = {}
            self._version = 0
            self._initialized = True

    def register(self, info: ProcedureInfo) -> None:
        """Register a ProcedureInfo entry by unique procedure name."""
        with self._lock:
            if info.name in self._procedures:
                msg = f"Procedure '{info.name}' is already registered"
                raise ValueError(msg)
            self._procedures[info.name] = info
            self._version += 1

    def unregister(self, name: str) -> bool:
        """Remove a registered procedure by name."""
        with self._lock:
            if name in self._procedures:
                del self._procedures[name]
                self._version += 1
                return True
            return False

    def get(self, name: str) -> ProcedureInfo | None:
        """Look up a registered ProcedureInfo by name."""
        with self._lock:
            return self._procedures.get(name)

    def get_all(self) -> dict[str, ProcedureInfo]:
        """Return a shallow copy of all registered procedures."""
        with self._lock:
            return dict(self._procedures)

    def get_version(self) -> str:
        """Compute a deterministic 16-char SHA-256 fingerprint over sorted canonical JSON of registered contracts."""
        with self._lock:
            payload = [_canonical_procedure_dict(self._procedures[name]) for name in sorted(self._procedures)]
            canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]

    def clear(self) -> None:
        """Clear all registered procedures."""
        with self._lock:
            self._procedures.clear()
            self._version += 1

    def __len__(self) -> int:
        with self._lock:
            return len(self._procedures)

    def __contains__(self, name: str) -> bool:
        with self._lock:
            return name in self._procedures


def get_procedure_registry() -> ProcedureRegistry:
    """Return the singleton ProcedureRegistry instance."""
    return ProcedureRegistry()


@overload
def procedure[**P, R](
    func: Callable[P, R],
    *,
    name: str | None = None,
    mcp: bool = False,
    mcp_description: str | None = None,
    mcp_hints: dict[str, bool] | None = None,
    grpc: bool = False,
) -> Callable[P, R]: ...


@overload
def procedure[**P, R](
    func: None = None,
    *,
    name: str | None = None,
    mcp: bool = False,
    mcp_description: str | None = None,
    mcp_hints: dict[str, bool] | None = None,
    grpc: bool = False,
) -> Callable[[Callable[P, R]], Callable[P, R]]: ...


def procedure[**P, R](
    func: Callable[P, R] | None = None,
    *,
    name: str | None = None,
    mcp: bool = False,
    mcp_description: str | None = None,
    mcp_hints: dict[str, bool] | None = None,
    grpc: bool = False,
) -> Callable[P, R] | Callable[[Callable[P, R]], Callable[P, R]]:
    """Register a typed function or coroutine in the global ProcedureRegistry."""
    info_attr = "__procedure_info__"

    def decorator(fn: Callable[P, R]) -> Callable[P, R]:
        proc_name = name if name is not None else fn.__name__
        extractor = TypeExtractor()
        raw_params, return_node = extractor.extract(fn)
        sig = inspect.signature(fn)

        visible_params: dict[str, ProcedureParam] = {}
        for param_name, param_node in raw_params.items():
            resolution = resolve_parameter_node(param_name, param_node)
            if not resolution.include_in_schema:
                continue
            sig_param = sig.parameters.get(param_name)
            has_default = sig_param is not None and sig_param.default is not inspect.Parameter.empty
            default_value = sig_param.default if (has_default and sig_param is not None) else None
            visible_params[param_name] = ProcedureParam(
                name=param_name,
                type_node=resolution.base_type,
                resolution=resolution,
                optional=has_default or not resolution.required,
                has_default=has_default,
                default=default_value,
            )

        sync_fn: Callable[P, R] = fn
        is_async_gen = inspect.isasyncgenfunction(fn)
        is_async = inspect.iscoroutinefunction(fn) or is_async_gen
        return_node = _resolve_procedure_return_node(fn, return_node, extractor)
        is_stream = is_async_gen or isinstance(_unwrap_annotated_node(return_node), StreamType)
        info = ProcedureInfo(
            name=proc_name,
            func=fn,
            params=visible_params,
            return_type=return_node,
            is_async=is_async,
            mcp_enabled=mcp,
            mcp_description=mcp_description or inspect.getdoc(fn),
            mcp_hints=mcp_hints,
            grpc_enabled=grpc,
            is_stream=is_stream,
        )
        get_procedure_registry().register(info)

        if is_async_gen:
            async_gen_fn = cast("Callable[P, AsyncIterator[Any]]", fn)

            @functools.wraps(fn)
            async def async_gen_wrapper(*args: P.args, **kwargs: P.kwargs) -> AsyncIterator[Any]:
                async for item in async_gen_fn(*args, **kwargs):
                    yield item

            setattr(async_gen_wrapper, info_attr, info)
            return cast("Callable[P, R]", async_gen_wrapper)

        if is_async:
            async_fn = cast("Callable[P, Coroutine[Any, Any, Any]]", fn)

            @functools.wraps(fn)
            async def async_wrapper(*args: P.args, **kwargs: P.kwargs) -> Any:
                return await async_fn(*args, **kwargs)

            setattr(async_wrapper, info_attr, info)
            return cast("Callable[P, R]", async_wrapper)

        @functools.wraps(fn)
        def sync_wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            return sync_fn(*args, **kwargs)

        setattr(sync_wrapper, info_attr, info)
        return sync_wrapper

    if func is not None:
        return decorator(func)
    return decorator


class ProcedureClientGenerator(SchemaEmitter):
    """Emit typed TypeScript RPC client declarations from ProcedureRegistry."""

    __slots__ = ("_ts_gen", "registry")

    def __init__(
        self,
        registry: ProcedureRegistry | None = None,
        declared: dict[str, ObjectType] | None = None,
    ) -> None:
        super().__init__(declared=declared)
        self.registry = registry if registry is not None else get_procedure_registry()
        self._ts_gen = TypeScriptGenerator(declared=self._declared)

    def generate_typescript_client(self) -> str:
        """Render TypeScript interfaces, ``ProcedureRpcClient``, and ``createProcedureClient``."""
        procedures = self.registry.get_all()
        for proc in procedures.values():
            self._collect_named_types(p.type_node for p in proc.params.values())
            self._collect_named_types((proc.return_type,))

        blocks: list[str] = ["// DO NOT EDIT: generated by Vertebra procedure codegen."]
        blocks.extend(
            self._render_interface(type_name, self._declared[type_name]) for type_name in sorted(self._declared)
        )

        sorted_names = sorted(procedures)
        iface_lines: list[str] = ["export interface ProcedureRpcClient {"]
        factory_lines: list[str] = [
            "export function createProcedureClient(",
            "  call: (name: string, args: Record<string, unknown>) => Promise<unknown> | AsyncIterable<unknown>,",
            "): ProcedureRpcClient {",
            "  return {",
        ]
        for proc_name in sorted_names:
            proc = procedures[proc_name]
            param_entries: list[str] = []
            for param in proc.params.values():
                wire_name = param.resolution.external_name or param.name
                key_repr = wire_name if wire_name.isidentifier() else encode_json(wire_name)
                opt = "?" if param.optional else ""
                param_entries.append(f"{key_repr}{opt}: {self._type_ref(param.type_node)}")
            params_sig = f"{{ {'; '.join(param_entries)} }}" if param_entries else "Record<string, never>"
            all_optional = not param_entries or all(param.optional for param in proc.params.values())
            param_arg = f"params?: {params_sig}" if all_optional else f"params: {params_sig}"
            ret_sig = self._return_ts_type(proc)
            quoted_name = encode_json(proc_name)
            iface_lines.append(f"  {quoted_name}: ({param_arg}) => {ret_sig};")
            factory_lines.append(f"    {quoted_name}: ({param_arg}): {ret_sig} => {{")
            factory_lines.append("      const payload: Record<string, unknown> = {};")
            factory_lines.append("      if (params !== undefined) {")
            factory_lines.append("        for (const [key, value] of Object.entries(params)) {")
            factory_lines.append("          if (value !== undefined) {")
            factory_lines.append("            payload[key] = value;")
            factory_lines.append("          }")
            factory_lines.append("        }")
            factory_lines.append("      }")
            factory_lines.append(f"      return call({quoted_name}, payload) as {ret_sig};")
            factory_lines.append("    },")

        iface_lines.append("}")
        factory_lines.extend(["  };", "}"])
        blocks.append("\n".join(iface_lines))
        blocks.append("\n".join(factory_lines))
        return "\n\n".join(blocks).strip() + "\n"

    def _return_ts_type(self, proc: ProcedureInfo) -> str:
        unwrapped = _unwrap_annotated_node(proc.return_type)
        if isinstance(unwrapped, StreamType):
            return f"AsyncIterable<{self._type_ref(unwrapped.item)}>"
        if proc.is_stream:
            return f"AsyncIterable<{self._type_ref(unwrapped)}>"
        return f"Promise<{self._type_ref(proc.return_type)}>"

    def _render_interface(self, name: str, obj: ObjectType) -> str:
        return self._ts_gen._render_interface(name, obj)

    def _type_ref(self, node: TypeNode) -> str:
        return self._ts_gen._type_ref(node)


def _unwrap_annotated_node(node: TypeNode) -> TypeNode:
    cursor = node
    while isinstance(cursor, AnnotatedType):
        cursor = cursor.base
    return cursor


_STREAM_RETURN_ORIGINS: frozenset[Any] = frozenset(
    {
        AsyncIterator,
        AsyncIterable,
        AsyncGenerator,
        typing.AsyncIterator,
        typing.AsyncIterable,
        typing.AsyncGenerator,
    }
)


def _resolve_procedure_return_node(
    fn: Callable[..., Any],
    extracted: TypeNode,
    extractor: TypeExtractor,
) -> TypeNode:
    """Resolve ``AsyncIterator``/``AsyncIterable``/``AsyncGenerator`` return hints into ``StreamType``."""
    if isinstance(_unwrap_annotated_node(extracted), StreamType):
        return extracted
    try:
        hints = typing.get_type_hints(fn, include_extras=True)
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
        hints = getattr(fn, "__annotations__", {}) or {}
    raw_return = hints.get("return")
    if raw_return is None:
        return extracted
    cursor = raw_return
    while typing.get_origin(cursor) is typing.Annotated:
        args = typing.get_args(cursor)
        cursor = args[0] if args else None
    if typing.get_origin(cursor) in _STREAM_RETURN_ORIGINS:
        args = typing.get_args(cursor)
        item_ann = args[0] if args else Any
        return StreamType(item=extractor.from_hint(item_ann))
    return extracted


def _canonical_value(value: Any) -> Any:
    """Convert arbitrary Python metadata/default values into deterministic JSON-serializable form."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, enum.Enum):
        return {
            "__enum__": f"{type(value).__module__}.{type(value).__qualname__}",
            "value": _canonical_value(value.value),
        }
    if isinstance(value, msgspec.Struct):
        return {
            "__struct__": f"{type(value).__module__}.{type(value).__qualname__}",
            "fields": {f: _canonical_value(getattr(value, f)) for f in sorted(value.__struct_fields__)},
        }
    if isinstance(value, Mapping):
        return {str(k): _canonical_value(value[k]) for k in sorted(value, key=str)}
    if isinstance(value, (set, frozenset)):
        items = [_canonical_value(v) for v in value]
        return sorted(items, key=lambda x: json.dumps(x, sort_keys=True, separators=(",", ":")))
    if isinstance(value, (list, tuple)):
        return [_canonical_value(v) for v in value]
    return repr(value)


def _canonical_type_node(node: TypeNode, seen: frozenset[str] = frozenset()) -> dict[str, Any]:
    """Serialize a ``TypeNode`` IR graph into a deterministic canonical dict preserving recursive structure."""
    if isinstance(node, AnnotatedType):
        return {
            "kind": "annotated",
            "base": _canonical_type_node(node.base, seen),
            "meta": _canonical_value(node.metadata),
        }
    if isinstance(node, PrimitiveType):
        return {"kind": "primitive", "name": node.kind, "format": node.format}
    if isinstance(node, LiteralType):
        return {"kind": "literal", "value": _canonical_value(node.value)}
    if isinstance(node, ArrayType):
        return {"kind": "array", "item": _canonical_type_node(node.item, seen)}
    if isinstance(node, TupleType):
        return {"kind": "tuple", "items": [_canonical_type_node(item, seen) for item in node.items]}
    if isinstance(node, StreamType):
        return {"kind": "stream", "item": _canonical_type_node(node.item, seen)}
    if isinstance(node, GenericType):
        return {
            "kind": "generic",
            "name": node.name,
            "params": [_canonical_type_node(p, seen) for p in node.params],
        }
    if isinstance(node, UnionType):
        variants = [_canonical_type_node(v, seen) for v in node.variants]
        variants.sort(key=lambda item: json.dumps(item, sort_keys=True, separators=(",", ":")))
        return {"kind": "union", "variants": variants}
    if isinstance(node, NamedTypeRef):
        return {"kind": "ref", "name": node.name, "origin": node.origin}
    if isinstance(node, ObjectType):
        identity = node.origin or node.name
        if identity and identity in seen:
            return {"kind": "ref", "name": node.name, "origin": node.origin}
        next_seen = seen | {identity} if identity else seen
        return {
            "kind": "object",
            "name": node.name,
            "origin": node.origin,
            "closed": node.closed,
            "fields": {k: _canonical_type_node(node.fields[k], next_seen) for k in sorted(node.fields)},
            "optional": sorted(node.optional_fields),
            "defaults": {k: _canonical_value(node.defaults[k]) for k in sorted(node.defaults)},
        }
    if isinstance(node, RawType):
        return {"kind": "raw", "ts": node.typescript}
    if isinstance(node, UnknownType):
        return {"kind": "unknown"}
    return {"kind": type(node).__name__}


def _canonical_procedure_dict(proc: ProcedureInfo) -> dict[str, Any]:
    """Serialize a ``ProcedureInfo`` contract into a deterministic canonical dictionary."""
    params_list: list[dict[str, Any]] = [
        {
            "name": p.name,
            "external_name": p.resolution.external_name,
            "location": p.resolution.location,
            "media_type": p.resolution.media_type,
            "constraints": _canonical_value(p.resolution.constraints),
            "has_default": p.has_default,
            "default": _canonical_value(p.default) if p.has_default else None,
            "optional": p.optional,
            "required": p.resolution.required,
            "type": _canonical_type_node(p.type_node),
        }
        for p in proc.params.values()
    ]
    stream_kind = (
        "server_stream"
        if (proc.is_stream or isinstance(_unwrap_annotated_node(proc.return_type), StreamType))
        else "unary"
    )
    return {
        "name": proc.name,
        "params": params_list,
        "return_type": _canonical_type_node(proc.return_type),
        "is_async": proc.is_async,
        "stream_kind": stream_kind,
        "mcp_enabled": proc.mcp_enabled,
        "mcp_description": proc.mcp_description,
        "mcp_hints": {k: bool(proc.mcp_hints[k]) for k in sorted(proc.mcp_hints)}
        if proc.mcp_hints is not None
        else None,
        "grpc_enabled": proc.grpc_enabled,
    }
