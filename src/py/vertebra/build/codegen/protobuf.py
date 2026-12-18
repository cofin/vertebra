"""Bidirectional Protobuf v3 (.proto) and gRPC service generator and parser."""

import inspect
import re
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING, Any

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
    StreamType,
    TypeNode,
    UnionType,
)
from vertebra.build.codegen._json_schema import resolve_parameter_node
from vertebra.build.codegen.metadata import RouteCollector, RouteMetadata
from vertebra.framework.app import Vertebra
from vertebra.framework.routing.procedures import ProcedureRouter
from vertebra.utils.text import pascalize, snake_case

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

__all__ = (
    "ProtoFieldSpec",
    "ProtoMessageSpec",
    "ProtoMethodSpec",
    "ProtoServiceSpec",
    "ProtoSpec",
    "ProtobufGenerator",
    "ProtobufParser",
)

_PROTO_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_PROTO_PACKAGE_STMT_RE = re.compile(r"^package\s+([a-zA-Z0-9_.]+)$")
_PROTO_BLOCK_HEADER_RE = re.compile(r"^(message|enum|oneof|service)\s+([A-Za-z_][A-Za-z0-9_]*)$")
_PROTO_SKIP_STMT_RE = re.compile(r"^(?:option|reserved|extensions|syntax|package|import)\b")
_PROTO_RPC_RE = re.compile(
    r"\brpc\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(\s*(stream\s+)?([A-Za-z0-9_.]+)\s*\)"
    r"\s*returns\s*\(\s*(stream\s+)?([A-Za-z0-9_.]+)\s*\)"
)
_PROTO_MAP_FIELD_RE = re.compile(
    r"^map<\s*([A-Za-z0-9_]+)\s*,\s*([A-Za-z0-9_.]+)\s*>\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(\d+)"
)
_PROTO_FIELD_RE = re.compile(r"^(?:(optional|repeated)\s+)?([A-Za-z0-9_.]+)\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(\d+)")

_PROTO_TO_PRIMITIVE: dict[str, str] = {
    "string": "string",
    "bool": "boolean",
    "bytes": "Uint8Array",
    "double": "number",
    "float": "number",
    "int32": "number",
    "int64": "number",
    "uint32": "number",
    "uint64": "number",
    "sint32": "number",
    "sint64": "number",
    "fixed32": "number",
    "fixed64": "number",
    "sfixed32": "number",
    "sfixed64": "number",
}

_PROTO_TO_PYTHON_TYPE: dict[str, Any] = {
    "string": str,
    "bool": bool,
    "bytes": bytes,
    "double": float,
    "float": float,
    "int32": int,
    "int64": int,
    "uint32": int,
    "uint64": int,
    "sint32": int,
    "sint64": int,
    "fixed32": int,
    "fixed64": int,
    "sfixed32": int,
    "sfixed64": int,
}

_PROTO_TO_PYTHON_STR: dict[str, str] = {
    "string": "str",
    "bool": "bool",
    "bytes": "bytes",
    "double": "float",
    "float": "float",
    "int32": "int",
    "int64": "int",
    "uint32": "int",
    "uint64": "int",
    "sint32": "int",
    "sint64": "int",
    "fixed32": "int",
    "fixed64": "int",
    "sfixed32": "int",
    "sfixed64": "int",
}


class ProtoFieldSpec(msgspec.Struct, frozen=True, gc=False):
    """Parsed field specification inside a Protobuf v3 message."""

    name: str
    proto_type: str
    number: int
    repeated: bool = False
    optional: bool = False
    map_value_type: str | None = None


class ProtoMessageSpec(msgspec.Struct, frozen=True, gc=False):
    """Parsed Protobuf v3 message definition."""

    name: str
    fields: tuple[ProtoFieldSpec, ...]


class ProtoMethodSpec(msgspec.Struct, frozen=True, gc=False):
    """Parsed gRPC method definition inside a Protobuf service."""

    name: str
    input_type: str
    output_type: str
    client_streaming: bool = False
    server_streaming: bool = False


class ProtoServiceSpec(msgspec.Struct, frozen=True, gc=False):
    """Parsed gRPC service block from a .proto file."""

    name: str
    methods: tuple[ProtoMethodSpec, ...]


class ProtoSpec(msgspec.Struct, frozen=True):
    """Complete parsed representation of a .proto v3 schema with codegen IR conversion."""

    package: str
    messages: dict[str, ProtoMessageSpec]
    enums: dict[str, tuple[str, ...]]
    services: dict[str, ProtoServiceSpec]
    declared_types: dict[str, ObjectType]
    routes: list[RouteMetadata]


class _RawProtoField(msgspec.Struct, frozen=True, gc=False):
    name: str
    raw_type: str
    number: int
    repeated: bool = False
    optional: bool = False
    map_value_raw_type: str | None = None


class _RawProtoEnum(msgspec.Struct, frozen=True, gc=False):
    short_name: str
    scope_path: tuple[str, ...]
    members: tuple[str, ...]


class _RawProtoMessage(msgspec.Struct, frozen=True, gc=False):
    short_name: str
    scope_path: tuple[str, ...]
    fields: tuple[_RawProtoField, ...]


def _strip_proto_comments(text: str) -> str:
    """Strip line and block comments while preserving string literals and line numbers."""
    out: list[str] = []
    i = 0
    n = len(text)
    in_string: str | None = None
    escaped = False

    while i < n:
        ch = text[i]
        if in_string is not None:
            out.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == in_string:
                in_string = None
            i += 1
            continue

        if ch in ('"', "'"):
            in_string = ch
            out.append(ch)
            i += 1
            continue

        if ch == "/" and i + 1 < n:
            nxt = text[i + 1]
            if nxt == "/":
                i += 2
                while i < n and text[i] != "\n":
                    i += 1
                continue
            if nxt == "*":
                start_line = text[:i].count("\n") + 1
                i += 2
                out.append(" ")
                closed = False
                while i < n:
                    if text[i] == "*" and i + 1 < n and text[i + 1] == "/":
                        i += 2
                        closed = True
                        break
                    if text[i] == "\n":
                        out.append("\n")
                    i += 1
                if not closed:
                    msg = f"Unterminated block comment in .proto schema at line {start_line}"
                    raise ValueError(msg)
                continue

        out.append(ch)
        i += 1

    return "".join(out)


def _find_matching_brace(text: str, open_idx: int) -> int:
    """Return the index of the '}' matching the '{' at open_idx, ignoring string literals."""
    depth = 1
    i = open_idx + 1
    n = len(text)
    in_string: str | None = None
    escaped = False

    while i < n:
        ch = text[i]
        if in_string is not None:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == in_string:
                in_string = None
            i += 1
            continue

        if ch in ('"', "'"):
            in_string = ch
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return i
        i += 1

    line_no = text[:open_idx].count("\n") + 1
    msg = f"Unbalanced '{{' in .proto schema at line {line_no}"
    raise ValueError(msg)


def _iter_scope_items(text: str) -> list[tuple[str, str | None]]:
    """Split a comment-stripped proto scope into (statement, block_body | None) pairs."""
    items: list[tuple[str, str | None]] = []
    n = len(text)
    i = 0
    start = 0
    bracket_depth = 0
    in_string: str | None = None
    escaped = False

    while i < n:
        ch = text[i]
        if in_string is not None:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == in_string:
                in_string = None
            i += 1
            continue

        if ch in ('"', "'"):
            in_string = ch
            i += 1
            continue

        if ch == "[":
            bracket_depth += 1
            i += 1
            continue

        if ch == "]":
            if bracket_depth == 0:
                line_no = text[:i].count("\n") + 1
                msg = f"Unbalanced ']' in .proto schema at line {line_no}"
                raise ValueError(msg)
            bracket_depth -= 1
            i += 1
            continue

        if ch == "}":
            line_no = text[:i].count("\n") + 1
            msg = f"Unbalanced '}}' in .proto schema at line {line_no}"
            raise ValueError(msg)

        if ch == "{":
            close_idx = _find_matching_brace(text, i)
            if bracket_depth > 0:
                i = close_idx + 1
                continue
            header = text[start:i].strip()
            if "=" in header:
                i = close_idx + 1
                continue
            items.append((header, text[i + 1 : close_idx]))
            start = close_idx + 1
            i = close_idx + 1
            continue

        if ch == ";" and bracket_depth == 0:
            stmt = text[start:i].strip()
            if stmt:
                items.append((stmt, None))
            start = i + 1

        i += 1

    if in_string is not None:
        msg = "Unterminated string literal in .proto schema"
        raise ValueError(msg)
    if bracket_depth != 0:
        msg = "Unbalanced '[' in .proto schema"
        raise ValueError(msg)

    trailing = text[start:].strip()
    if trailing:
        items.append((trailing, None))

    return items


def _parse_enum_body(body: str) -> tuple[str, ...]:
    """Extract enum member identifiers from a comment-stripped enum block body."""
    members: list[str] = []
    for stmt, block_body in _iter_scope_items(body):
        if block_body is not None or _PROTO_SKIP_STMT_RE.match(stmt):
            continue
        if "=" in stmt:
            member_name = stmt.split("=", 1)[0].strip()
            if _PROTO_IDENT_RE.fullmatch(member_name):
                members.append(member_name)
    return tuple(members)


def _parse_field_statement(stmt: str, *, force_optional: bool = False) -> _RawProtoField | None:
    """Parse a field or map declaration statement inside a message or oneof block."""
    if not stmt or _PROTO_SKIP_STMT_RE.match(stmt):
        return None
    map_m = _PROTO_MAP_FIELD_RE.match(stmt)
    if map_m:
        key_t, val_t, fname, fnum = map_m.groups()
        return _RawProtoField(
            name=fname,
            raw_type=key_t,
            number=int(fnum),
            optional=force_optional,
            map_value_raw_type=val_t,
        )
    field_m = _PROTO_FIELD_RE.match(stmt)
    if field_m:
        qualifier, ftype, fname, fnum = field_m.groups()
        return _RawProtoField(
            name=fname,
            raw_type=ftype,
            number=int(fnum),
            repeated=(qualifier == "repeated"),
            optional=force_optional or (qualifier == "optional"),
        )
    return None


def _collect_message_definitions(
    msg_name: str,
    body: str,
    scope_path: tuple[str, ...],
    raw_messages: list[_RawProtoMessage],
    raw_enums: list[_RawProtoEnum],
) -> None:
    """Recursively collect nested enums, nested messages, oneof fields, and fields from a message body."""
    child_scope = (*scope_path, msg_name)
    fields: list[_RawProtoField] = []

    for header, block_body in _iter_scope_items(body):
        if block_body is None:
            parsed_field = _parse_field_statement(header)
            if parsed_field is not None:
                fields.append(parsed_field)
            continue

        block_match = _PROTO_BLOCK_HEADER_RE.match(header)
        if block_match is None:
            _iter_scope_items(block_body)
            continue

        kw, block_name = block_match.groups()
        if kw == "message":
            _collect_message_definitions(block_name, block_body, child_scope, raw_messages, raw_enums)
        elif kw == "enum":
            raw_enums.append(
                _RawProtoEnum(
                    short_name=block_name,
                    scope_path=child_scope,
                    members=_parse_enum_body(block_body),
                )
            )
        elif kw == "oneof":
            for oneof_stmt, oneof_sub_body in _iter_scope_items(block_body):
                if oneof_sub_body is not None:
                    _iter_scope_items(oneof_sub_body)
                    continue
                oneof_field = _parse_field_statement(oneof_stmt, force_optional=True)
                if oneof_field is not None:
                    fields.append(oneof_field)

    raw_messages.append(
        _RawProtoMessage(
            short_name=msg_name,
            scope_path=scope_path,
            fields=tuple(fields),
        )
    )


def _resolve_proto_type(
    raw_type: str,
    package: str,
    current_scope: tuple[str, ...],
    qualified_to_id: "Mapping[str, str]",
    short_to_id: "Mapping[str, str]",
) -> str:
    """Resolve a proto type reference from current_scope to its registered Python-valid identifier."""
    if raw_type in _PROTO_TO_PRIMITIVE:
        return raw_type
    cleaned = raw_type.lstrip(".")
    if package and cleaned.startswith(f"{package}."):
        cleaned = cleaned[len(package) + 1 :]
    for depth in range(len(current_scope), -1, -1):
        candidate = ".".join((*current_scope[:depth], cleaned))
        if candidate in qualified_to_id:
            return qualified_to_id[candidate]
    tail = cleaned.rsplit(".", 1)[-1]
    if tail in short_to_id:
        return short_to_id[tail]
    return tail


class ProtobufParser:
    """Parse .proto v3 files into ProtoSpec, codegen IR (ObjectType + RouteMetadata), and runtime msgspec types."""

    @staticmethod
    def _extract_named_blocks(text: str, keyword: str) -> list[tuple[str, str]]:
        """Extract top-level balanced `{ ... }` blocks matching `<keyword> <Name> { ... }`."""
        pattern = re.compile(rf"^{re.escape(keyword)}\s+([A-Za-z_][A-Za-z0-9_]*)$")
        blocks: list[tuple[str, str]] = []
        for header, body in _iter_scope_items(text):
            if body is None:
                continue
            match = pattern.match(header)
            if match is not None:
                blocks.append((match.group(1), body))
        return blocks

    @classmethod
    def parse(cls, proto_source: str | Path) -> ProtoSpec:
        """Parse a .proto source string or file path into a ProtoSpec."""
        text = proto_source.read_text(encoding="utf-8") if isinstance(proto_source, Path) else str(proto_source)
        cleaned = _strip_proto_comments(text)

        top_items = _iter_scope_items(cleaned)
        package = "vertebra.v1"
        for stmt, block_body in top_items:
            if block_body is not None:
                continue
            pkg_match = _PROTO_PACKAGE_STMT_RE.match(stmt)
            if pkg_match is not None:
                package = pkg_match.group(1)
                break

        raw_enums: list[_RawProtoEnum] = []
        for enum_name, enum_body in cls._extract_named_blocks(cleaned, "enum"):
            raw_enums.append(
                _RawProtoEnum(
                    short_name=enum_name,
                    scope_path=(),
                    members=_parse_enum_body(enum_body),
                )
            )

        raw_messages: list[_RawProtoMessage] = []
        for msg_name, msg_body in cls._extract_named_blocks(cleaned, "message"):
            _collect_message_definitions(msg_name, msg_body, (), raw_messages, raw_enums)

        short_name_counts: Counter[str] = Counter(
            [item.short_name for item in raw_messages] + [item.short_name for item in raw_enums]
        )
        used_ids: set[str] = set()
        qualified_to_id: dict[str, str] = {}
        short_to_id: dict[str, str] = {}

        def _assign_id(short_name: str, scope_path: tuple[str, ...]) -> str:
            qname = ".".join((*scope_path, short_name))
            if not scope_path or (short_name_counts[short_name] == 1 and short_name not in used_ids):
                ident = short_name
            else:
                base = "_".join((*scope_path, short_name))
                ident = base
                suffix = 2
                while ident in used_ids:
                    ident = f"{base}_{suffix}"
                    suffix += 1
            used_ids.add(ident)
            qualified_to_id[qname] = ident
            if short_name_counts[short_name] == 1:
                short_to_id[short_name] = ident
            return ident

        for raw_msg in raw_messages:
            if not raw_msg.scope_path:
                _assign_id(raw_msg.short_name, raw_msg.scope_path)
        for raw_enum in raw_enums:
            if not raw_enum.scope_path:
                _assign_id(raw_enum.short_name, raw_enum.scope_path)

        enums: dict[str, tuple[str, ...]] = {}
        for raw_enum in raw_enums:
            qname = ".".join((*raw_enum.scope_path, raw_enum.short_name))
            enum_id = (
                qualified_to_id[qname]
                if qname in qualified_to_id
                else _assign_id(raw_enum.short_name, raw_enum.scope_path)
            )
            enums[enum_id] = raw_enum.members

        for raw_msg in raw_messages:
            qname = ".".join((*raw_msg.scope_path, raw_msg.short_name))
            if qname not in qualified_to_id:
                _assign_id(raw_msg.short_name, raw_msg.scope_path)

        messages: dict[str, ProtoMessageSpec] = {}
        for raw_msg in raw_messages:
            qname = ".".join((*raw_msg.scope_path, raw_msg.short_name))
            msg_id = qualified_to_id[qname]
            current_scope = (*raw_msg.scope_path, raw_msg.short_name)
            resolved_fields_list: list[ProtoFieldSpec] = []
            for raw_field in raw_msg.fields:
                resolved_type = _resolve_proto_type(
                    raw_field.raw_type,
                    package,
                    current_scope,
                    qualified_to_id,
                    short_to_id,
                )
                resolved_map_val = (
                    _resolve_proto_type(
                        raw_field.map_value_raw_type,
                        package,
                        current_scope,
                        qualified_to_id,
                        short_to_id,
                    )
                    if raw_field.map_value_raw_type is not None
                    else None
                )
                resolved_fields_list.append(
                    ProtoFieldSpec(
                        name=raw_field.name,
                        proto_type=resolved_type,
                        number=raw_field.number,
                        repeated=raw_field.repeated,
                        optional=raw_field.optional,
                        map_value_type=resolved_map_val,
                    )
                )
            messages[msg_id] = ProtoMessageSpec(name=msg_id, fields=tuple(resolved_fields_list))

        services: dict[str, ProtoServiceSpec] = {}
        for svc_name, svc_body in cls._extract_named_blocks(cleaned, "service"):
            methods: list[ProtoMethodSpec] = []
            for header, rpc_block in _iter_scope_items(svc_body):
                if rpc_block is not None:
                    _iter_scope_items(rpc_block)
                rpc_match = _PROTO_RPC_RE.search(header)
                if rpc_match is None:
                    continue
                m_name, c_stream, in_type, s_stream, out_type = rpc_match.groups()
                methods.append(
                    ProtoMethodSpec(
                        name=m_name,
                        input_type=_resolve_proto_type(in_type, package, (), qualified_to_id, short_to_id),
                        output_type=_resolve_proto_type(out_type, package, (), qualified_to_id, short_to_id),
                        client_streaming=bool(c_stream),
                        server_streaming=bool(s_stream),
                    )
                )
            services[svc_name] = ProtoServiceSpec(name=svc_name, methods=tuple(methods))

        declared_types: dict[str, ObjectType] = {}
        for msg_name, msg_spec in messages.items():
            ir_fields: dict[str, TypeNode] = {}
            opt_fields: set[str] = set()
            for f in msg_spec.fields:
                node = cls._field_to_ir_node(f, messages, enums, declared_types)
                ir_fields[f.name] = node
                if f.optional:
                    opt_fields.add(f.name)
            declared_types[msg_name] = ObjectType(
                name=msg_name,
                fields=ir_fields,
                optional_fields=opt_fields,
            )

        for msg_name, obj_type in list(declared_types.items()):
            resolved_fields: dict[str, TypeNode] = {
                fname: cls._resolve_ir_forward_refs(fnode, declared_types) for fname, fnode in obj_type.fields.items()
            }
            declared_types[msg_name] = ObjectType(
                name=msg_name,
                fields=resolved_fields,
                optional_fields=obj_type.optional_fields,
            )

        routes: list[RouteMetadata] = []
        for svc_name, svc in services.items():
            for method in svc.methods:
                in_obj = declared_types.get(method.input_type, ObjectType(name=method.input_type, fields={}))
                out_obj: TypeNode = declared_types.get(
                    method.output_type,
                    ObjectType(name=method.output_type, fields={}),
                )
                if method.server_streaming:
                    out_obj = StreamType(out_obj)
                snake_name = cls._to_snake_case(method.name)
                grpc_path = f"/{package}.{svc_name}/{method.name}"
                routes.append(
                    RouteMetadata(
                        operation_id=f"post.{package.replace('.', '_')}.{svc_name}.{snake_name}",
                        handler_fn=None,
                        source_file=Path(proto_source) if isinstance(proto_source, Path) else Path("<proto>"),
                        params={"body": in_obj},
                        return_type=out_obj,
                        path=grpc_path,
                        method="POST",
                        handler_name=snake_name,
                    )
                )

        return ProtoSpec(
            package=package,
            messages=messages,
            enums=enums,
            services=services,
            declared_types=declared_types,
            routes=routes,
        )

    @classmethod
    def _resolve_ir_forward_refs(
        cls,
        node: TypeNode,
        declared_types: "Mapping[str, ObjectType]",
    ) -> TypeNode:
        if isinstance(node, NamedTypeRef) and node.name in declared_types:
            return declared_types[node.name]
        if isinstance(node, ArrayType) and isinstance(node.item, NamedTypeRef) and node.item.name in declared_types:
            return ArrayType(declared_types[node.item.name])
        if isinstance(node, UnionType):
            resolved_variants = tuple(
                declared_types[v.name] if isinstance(v, NamedTypeRef) and v.name in declared_types else v
                for v in node.variants
            )
            return UnionType(resolved_variants)
        if (
            isinstance(node, GenericType)
            and node.name == "Record"
            and len(node.params) == 2
            and isinstance(node.params[1], NamedTypeRef)
            and node.params[1].name in declared_types
        ):
            return GenericType(name="Record", params=(node.params[0], declared_types[node.params[1].name]))
        return node

    @classmethod
    def _field_to_ir_node(
        cls,
        field: ProtoFieldSpec,
        messages: "Mapping[str, ProtoMessageSpec]",
        enums: "Mapping[str, tuple[str, ...]]",
        declared: "Mapping[str, ObjectType]",
    ) -> TypeNode:
        if field.map_value_type is not None:
            val_node = cls._scalar_or_ref_to_ir(field.map_value_type, messages, enums, declared)
            return GenericType(name="Record", params=(PrimitiveType("string"), val_node))
        base = cls._scalar_or_ref_to_ir(field.proto_type, messages, enums, declared)
        if field.repeated:
            return ArrayType(base)
        if field.optional:
            return UnionType((base, PrimitiveType("null")))
        return base

    @classmethod
    def _scalar_or_ref_to_ir(
        cls,
        proto_type: str,
        messages: "Mapping[str, ProtoMessageSpec]",
        enums: "Mapping[str, tuple[str, ...]]",
        declared: "Mapping[str, ObjectType]",
    ) -> TypeNode:
        if proto_type in _PROTO_TO_PRIMITIVE:
            return PrimitiveType(_PROTO_TO_PRIMITIVE[proto_type])
        if proto_type in enums:
            variants = tuple(LiteralType(member) for member in enums[proto_type])
            return UnionType(variants) if variants else PrimitiveType("string")
        if proto_type in declared:
            return declared[proto_type]
        if proto_type in messages:
            return NamedTypeRef(proto_type)
        return PrimitiveType("string")

    @staticmethod
    def _to_snake_case(name: str) -> str:
        return snake_case(name)


class ProtobufGenerator(SchemaEmitter):
    """Bidirectional .proto v3 generator and parser for routes, procedures, and msgspec structs."""

    __slots__ = ("package", "service_name")

    def __init__(
        self,
        package: str = "vertebra.v1",
        service_name: str = "VertebraService",
        declared: dict[str, ObjectType] | None = None,
    ) -> None:
        super().__init__(declared=declared)
        self.package = package
        self.service_name = service_name

    def generate(self, routes: "Iterable[RouteMetadata]") -> str:
        """Render a complete proto3 definition file from RouteMetadata."""
        route_list = list(routes)
        synthetic_messages: list[tuple[str, dict[str, TypeNode]]] = []
        rpc_lines: list[str] = []
        seen_rpcs: set[str] = set()

        for route in route_list:
            visible_fields: dict[str, TypeNode] = {}
            for param_name, param_node in route.params.items():
                res = resolve_parameter_node(param_name, param_node)
                if not res.include_in_schema:
                    continue
                visible_fields[param_name] = res.base_type
                self._collect_objects(res.base_type)
            self._collect_objects(route.return_type)

            rpc_name = self._to_pascal_case(route.handler_name)
            if rpc_name in seen_rpcs:
                continue
            seen_rpcs.add(rpc_name)

            if len(visible_fields) == 1:
                only_node = next(iter(visible_fields.values()))
                if isinstance(only_node, ObjectType) and only_node.name:
                    req_type = only_node.name
                else:
                    req_type = f"{rpc_name}Request"
                    synthetic_messages.append((req_type, visible_fields))
            else:
                req_type = f"{rpc_name}Request"
                synthetic_messages.append((req_type, visible_fields))

            is_stream_resp = isinstance(route.return_type, StreamType)
            resp_node = route.return_type.item if isinstance(route.return_type, StreamType) else route.return_type
            if isinstance(resp_node, ObjectType) and resp_node.name:
                resp_type = resp_node.name
            else:
                resp_type = f"{rpc_name}Response"
                synthetic_messages.append((resp_type, {"result": resp_node}))

            stream_prefix = "stream " if is_stream_resp else ""
            rpc_lines.append(f"  rpc {rpc_name} ({req_type}) returns ({stream_prefix}{resp_type});")

        blocks: list[str] = [
            'syntax = "proto3";',
            f"package {self.package};",
        ]

        blocks.extend(
            self._render_message(name, self._declared[name].fields, self._declared[name].optional_fields)
            for name in sorted(self._declared)
        )

        for msg_name, msg_fields in synthetic_messages:
            if msg_name not in self._declared:
                blocks.append(self._render_message(msg_name, msg_fields, set()))

        service_block = [f"service {self.service_name} {{", *rpc_lines, "}"]
        blocks.append("\n".join(service_block))
        return "\n\n".join(blocks).strip() + "\n"

    def generate_from_app(self, app: Any) -> str:
        """Extract all routes and procedures from a Vertebra app or ProcedureRouter and render a .proto v3 schema."""
        raw_routes = RouteCollector().collect(app)
        proc_routes = _extract_procedure_routes(app)
        proc_names = {r.handler_name for r in proc_routes}
        routes = [r for r in raw_routes if not (r.handler_name.startswith("rpc_") and r.handler_name[4:] in proc_names)]
        existing_handlers = {r.handler_name for r in routes}
        routes.extend(pr for pr in proc_routes if pr.handler_name not in existing_handlers)
        return self.generate(routes)

    @staticmethod
    def parse_proto(proto_source: str | Path) -> ProtoSpec:
        """Parse a .proto v3 schema into a ProtoSpec with ObjectType and RouteMetadata IR."""
        return ProtobufParser.parse(proto_source)

    @staticmethod
    def _is_flat_primitive_message(msg_spec: ProtoMessageSpec) -> bool:
        return all(
            not f.repeated and f.map_value_type is None and f.proto_type in _PROTO_TO_PYTHON_TYPE
            for f in msg_spec.fields
        )

    @classmethod
    def load_runtime_types(cls, proto_source: str | Path) -> dict[str, type[msgspec.Struct]]:
        """Dynamically construct msgspec.Struct classes from a .proto v3 schema.

        Messages with strictly flat scalar primitive fields use ``gc=False``; messages containing
        repeated fields, maps, or nested message references retain ``gc=True``.
        """
        spec = ProtobufParser.parse(proto_source)
        created: dict[str, type[msgspec.Struct]] = {}
        for msg_name, msg_spec in spec.messages.items():
            fields_def: list[tuple[str, Any] | tuple[str, Any, Any]] = []
            required_fields: list[tuple[str, Any]] = []
            optional_fields: list[tuple[str, Any, Any]] = []
            for f in msg_spec.fields:
                py_type = cls._resolve_runtime_field_type(f, created)
                if f.optional:
                    optional_fields.append((f.name, py_type | None, None))
                elif f.repeated:
                    list_type: Any = list.__class_getitem__(py_type)
                    optional_fields.append((f.name, list_type, msgspec.field(default_factory=list)))
                elif f.map_value_type is not None:
                    val_t: Any = _PROTO_TO_PYTHON_TYPE.get(f.map_value_type, created.get(f.map_value_type, Any))
                    dict_type: Any = dict.__class_getitem__((str, val_t))
                    optional_fields.append((f.name, dict_type, msgspec.field(default_factory=dict)))
                else:
                    required_fields.append((f.name, py_type))
            fields_def.extend(required_fields)
            fields_def.extend(optional_fields)
            if cls._is_flat_primitive_message(msg_spec):
                struct_cls = msgspec.defstruct(
                    msg_name,
                    fields_def,
                    frozen=True,
                    gc=False,
                )
            else:
                struct_cls = msgspec.defstruct(
                    msg_name,
                    fields_def,
                    frozen=True,
                )
            created[msg_name] = struct_cls
        return created

    @classmethod
    def generate_python_stubs(cls, proto_source: str | Path) -> str:
        """Generate Python source code defining msgspec.Struct classes and a ProcedureRouter from a .proto schema."""
        spec = ProtobufParser.parse(proto_source)
        lines: list[str] = [
            '"""Generated by Vertebra ProtobufGenerator from .proto schema."""',
            "",
            "import msgspec",
            "",
            "from vertebra.framework.routing.procedures import ProcedureRouter",
        ]

        declared: set[str] = set()
        for msg_name, msg_spec in spec.messages.items():
            lines.append("")
            lines.append("")
            if cls._is_flat_primitive_message(msg_spec):
                lines.append(f"class {msg_name}(msgspec.Struct, frozen=True, gc=False):")
            else:
                lines.append(f"class {msg_name}(msgspec.Struct, frozen=True):")
            if not msg_spec.fields:
                declared.add(msg_name)
                lines.append("    pass")
                continue
            req_lines: list[str] = []
            opt_lines: list[str] = []
            for field in msg_spec.fields:
                proto_type = (field.map_value_type or field.proto_type).rsplit(".", 1)[-1]
                annotation = _PROTO_TO_PYTHON_STR.get(proto_type, proto_type)
                default = ""
                if field.map_value_type is not None:
                    annotation = f"dict[str, {annotation}]"
                    default = " = msgspec.field(default_factory=dict)"
                elif field.repeated:
                    annotation = f"list[{annotation}]"
                    default = " = msgspec.field(default_factory=list)"
                elif field.optional:
                    annotation = f"{annotation} | None"
                    default = " = None"
                if proto_type not in _PROTO_TO_PYTHON_STR and proto_type not in declared:
                    annotation = repr(annotation)
                target = opt_lines if default else req_lines
                target.append(f"    {field.name}: {annotation}{default}")
            declared.add(msg_name)
            lines.extend(req_lines)
            lines.extend(opt_lines)

        for svc_name, svc in spec.services.items():
            lines.append("")
            lines.append("")
            lines.append(f"def create_{ProtobufParser._to_snake_case(svc_name)}_router() -> ProcedureRouter:")
            lines.append(f'    router = ProcedureRouter(prefix="/{spec.package}.{svc_name}")')
            for method in svc.methods:
                dec = "subscription" if method.server_streaming else "mutation"
                snake_m = ProtobufParser._to_snake_case(method.name)
                lines.append(
                    f'    @router.{dec}(name="{method.name}", input_type={method.input_type}, output_type={method.output_type})'
                )
                lines.append(f"    async def {snake_m}(payload: {method.input_type}) -> {method.output_type}:")
                lines.append(f'        msg = "Unimplemented gRPC method {svc_name}.{method.name}"')
                lines.append("        raise NotImplementedError(msg)")
            lines.append("    return router")

        return "\n".join(lines) + "\n"

    @staticmethod
    def _resolve_runtime_field_type(
        field: ProtoFieldSpec,
        created: "Mapping[str, type[msgspec.Struct]]",
    ) -> Any:
        if field.proto_type in _PROTO_TO_PYTHON_TYPE:
            return _PROTO_TO_PYTHON_TYPE[field.proto_type]
        if field.proto_type in created:
            return created[field.proto_type]
        return Any

    def _render_message(
        self,
        name: str,
        fields: dict[str, TypeNode],
        optional_fields: set[str],
    ) -> str:
        lines = [f"message {name} {{"]
        for index, (field_name, field_type) in enumerate(fields.items(), start=1):
            proto_type = self._node_to_proto_type(field_type, is_optional=field_name in optional_fields)
            lines.append(f"  {proto_type} {field_name} = {index};")
        lines.append("}")
        return "\n".join(lines)

    def _node_to_proto_type(self, node: TypeNode, *, is_optional: bool = False) -> str:
        if isinstance(node, AnnotatedType):
            return self._node_to_proto_type(node.base, is_optional=is_optional)
        if isinstance(node, GenericType) and node.name == "Record" and len(node.params) == 2:
            val_proto = self._node_to_proto_type(node.params[1])
            return f"map<string, {val_proto}>"
        if isinstance(node, ArrayType):
            return f"repeated {self._node_to_proto_type(node.item)}"
        if isinstance(node, UnionType):
            non_null = [v for v in node.variants if not (isinstance(v, PrimitiveType) and v.kind == "null")]
            if len(non_null) == 1:
                return f"optional {self._node_to_proto_type(non_null[0])}"
            return "string"
        if isinstance(node, ObjectType) and node.name:
            prefix = "optional " if is_optional else ""
            return f"{prefix}{node.name}"
        if isinstance(node, NamedTypeRef):
            prefix = "optional " if is_optional else ""
            return f"{prefix}{node.name}"
        if isinstance(node, PrimitiveType):
            scalar = self._primitive_to_proto(node.kind, node.format)
            return f"optional {scalar}" if is_optional else scalar
        return "string"

    @staticmethod
    def _primitive_to_proto(kind: str, fmt: str | None = None) -> str:
        if kind == "number" and fmt == "integer":
            return "int64"
        mapping = {
            "string": "string",
            "number": "double",
            "boolean": "bool",
            "Uint8Array": "bytes",
        }
        return mapping.get(kind, "string")

    @staticmethod
    def _to_pascal_case(identifier: str) -> str:
        return pascalize(identifier)


def _extract_procedure_routes(app: Any) -> list[RouteMetadata]:
    """Extract RouteMetadata from a ProcedureRouter or a Vertebra app."""
    if isinstance(app, ProcedureRouter):
        router = app
    elif isinstance(app, Vertebra):
        router = app.procedure_router
    else:
        return []

    extractor = TypeExtractor()
    extracted: list[RouteMetadata] = []
    prefix = router.prefix.rstrip("/")
    for proc_name, proc in router.procedures.items():
        fn = proc.fn
        params, return_type = extractor.extract(fn)
        if proc.input_type is not None and not params:
            params = {"payload": extractor.from_hint(proc.input_type)}
        if proc.output_type is not None:
            return_type = extractor.from_hint(proc.output_type)
        if proc.kind == "subscription" and not isinstance(return_type, StreamType):
            return_type = StreamType(return_type)
        path = f"{prefix}/{proc_name}"
        extracted.append(
            RouteMetadata(
                operation_id=f"rpc.{proc_name}",
                handler_fn=fn,
                source_file=Path(inspect.getsourcefile(fn) or "<procedure>"),
                params=params,
                return_type=return_type,
                path=path,
                method="POST",
                handler_name=proc_name,
            )
        )
    return extracted
