"""Bidirectional Protobuf v3 (.proto) and gRPC service generator and parser."""

import enum
import inspect
import keyword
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
    RawType,
    StreamType,
    TypeNode,
    UnionType,
    UnknownType,
)
from vertebra.build.codegen._json_schema import resolve_parameter_node
from vertebra.build.codegen.metadata import RouteCollector, RouteMetadata
from vertebra.framework.app import Vertebra
from vertebra.framework.routing.procedures import ProcedureRouter
from vertebra.utils.text import pascalize, snake_case

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

__all__ = (
    "ProtoFieldSpec",
    "ProtoMessageSpec",
    "ProtoMethodSpec",
    "ProtoServiceSpec",
    "ProtoSpec",
    "ProtobufGenerator",
    "ProtobufParser",
)

_PROTO_PACKAGE_STMT_RE = re.compile(r"^package\s+([a-zA-Z0-9_.]+)$")
_PROTO_IMPORT_STMT_RE = re.compile(r'^import\s+(?:(?:public|weak)\s+)?["\']([^"\']+)["\']$')
_PROTO_ENUM_MEMBER_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(-?\d+)(?:\s*\[.*\])?$")
_PROTO_RESERVED_STMT_RE = re.compile(r"^reserved\s+(.+)$")
_PROTO_BLOCK_HEADER_RE = re.compile(r"^(message|enum|oneof|service)\s+([A-Za-z_][A-Za-z0-9_]*)$")
_PROTO_SKIP_STMT_RE = re.compile(r"^(?:option|reserved|extensions|syntax|package|import)\b")
_PROTO_RPC_RE = re.compile(
    r"\brpc\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(\s*(stream\s+)?([A-Za-z0-9_.]+)\s*\)"
    r"\s*returns\s*\(\s*(stream\s+)?([A-Za-z0-9_.]+)\s*\)"
)
_PROTO_MAP_FIELD_RE = re.compile(
    r"^map<\s*([A-Za-z0-9_.]+)\s*,\s*([A-Za-z0-9_.]+)\s*>\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(-?\d+)"
)
_PROTO_FIELD_RE = re.compile(r"^(?:(optional|repeated)\s+)?([A-Za-z0-9_.]+)\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(-?\d+)")

PROTO_MAX_TAG = (1 << 29) - 1
PROTO_RESERVED_TAG_START = 19000
PROTO_RESERVED_TAG_END = 19999
VALID_PROTO_MAP_KEYS: frozenset[str] = frozenset(
    {
        "int32",
        "int64",
        "uint32",
        "uint64",
        "sint32",
        "sint64",
        "fixed32",
        "fixed64",
        "sfixed32",
        "sfixed64",
        "bool",
        "string",
    }
)
_BUILTIN_EMPTY_IMPORT = "google/protobuf/empty.proto"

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
    map_key_type: str | None = None
    oneof: str | None = None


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
    imports: tuple[str, ...] = ()
    enum_numbers: dict[str, dict[str, int]] = msgspec.field(default_factory=dict)


class ProtobufParser:
    """Parse .proto v3 files into ProtoSpec, codegen IR (ObjectType + RouteMetadata), and runtime msgspec types."""

    @staticmethod
    def _parse_header(cleaned: str) -> tuple[str, list[str]]:
        package = "vertebra.v1"
        parsed_imports: list[str] = []
        for stmt, block_body in _iter_scope_items(cleaned):
            if block_body is not None:
                continue
            pkg_match = _PROTO_PACKAGE_STMT_RE.match(stmt)
            if pkg_match is not None:
                package = pkg_match.group(1)
                continue
            imp_match = _PROTO_IMPORT_STMT_RE.match(stmt)
            if imp_match is not None:
                imp_path = imp_match.group(1)
                if imp_path not in parsed_imports:
                    parsed_imports.append(imp_path)
        return package, parsed_imports

    @classmethod
    def _collect_declarations(cls, cleaned: str) -> "tuple[list[_RawProtoMessage], list[_RawProtoEnum]]":
        raw_enums: list[_RawProtoEnum] = []
        seen_top_names: set[str] = set()
        for enum_name, enum_body in cls._extract_named_blocks(cleaned, "enum"):
            if enum_name in seen_top_names:
                raise ValueError(f"Duplicate top-level proto declaration {enum_name!r}")
            seen_top_names.add(enum_name)
            members, member_numbers = _parse_enum_body_with_numbers(enum_body)
            raw_enums.append(
                _RawProtoEnum(short_name=enum_name, scope_path=(), members=members, numbers=member_numbers)
            )
        raw_messages: list[_RawProtoMessage] = []
        for msg_name, msg_body in cls._extract_named_blocks(cleaned, "message"):
            if msg_name in seen_top_names:
                raise ValueError(f"Duplicate top-level proto declaration {msg_name!r}")
            seen_top_names.add(msg_name)
            _collect_message_definitions(msg_name, msg_body, (), raw_messages, raw_enums)
        return raw_messages, raw_enums

    @staticmethod
    def _assign_type_ids(
        raw_messages: "Sequence[_RawProtoMessage]",
        raw_enums: "Sequence[_RawProtoEnum]",
    ) -> tuple[dict[str, str], dict[str, str], dict[str, tuple[str, ...]], dict[str, dict[str, int]]]:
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
        enum_numbers: dict[str, dict[str, int]] = {}
        for raw_enum in raw_enums:
            qname = ".".join((*raw_enum.scope_path, raw_enum.short_name))
            enum_id = (
                qualified_to_id[qname]
                if qname in qualified_to_id
                else _assign_id(raw_enum.short_name, raw_enum.scope_path)
            )
            enums[enum_id] = raw_enum.members
            enum_numbers[enum_id] = dict(raw_enum.numbers)

        for raw_msg in raw_messages:
            qname = ".".join((*raw_msg.scope_path, raw_msg.short_name))
            if qname not in qualified_to_id:
                _assign_id(raw_msg.short_name, raw_msg.scope_path)

        return qualified_to_id, short_to_id, enums, enum_numbers

    @staticmethod
    def _build_message_specs(
        raw_messages: "Sequence[_RawProtoMessage]",
        package: str,
        qualified_to_id: dict[str, str],
        short_to_id: dict[str, str],
        imported_symbols: set[str],
        imported_short_map: dict[str, str],
        ambiguous_short: set[str],
    ) -> dict[str, ProtoMessageSpec]:
        messages: dict[str, ProtoMessageSpec] = {}
        for raw_msg in raw_messages:
            qname = ".".join((*raw_msg.scope_path, raw_msg.short_name))
            msg_id = qualified_to_id[qname]
            current_scope = (*raw_msg.scope_path, raw_msg.short_name)
            resolved_fields_list: list[ProtoFieldSpec] = []
            for raw_field in raw_msg.fields:
                is_map = raw_field.map_value_raw_type is not None
                target_raw_type = (
                    raw_field.map_value_raw_type if raw_field.map_value_raw_type is not None else raw_field.raw_type
                )
                resolved_type = _resolve_proto_type(
                    target_raw_type,
                    package,
                    current_scope,
                    qualified_to_id,
                    short_to_id,
                    imported_symbols=imported_symbols,
                    imported_short_map=imported_short_map,
                    ambiguous_short=ambiguous_short,
                )
                resolved_fields_list.append(
                    ProtoFieldSpec(
                        name=raw_field.name,
                        proto_type=raw_field.raw_type if is_map else resolved_type,
                        number=raw_field.number,
                        repeated=False if is_map else raw_field.repeated,
                        optional=False if is_map else raw_field.optional,
                        map_value_type=resolved_type if is_map else None,
                        map_key_type=raw_field.raw_type if is_map else None,
                        oneof=raw_field.oneof,
                    )
                )
            messages[msg_id] = ProtoMessageSpec(name=msg_id, fields=tuple(resolved_fields_list))
        return messages

    @classmethod
    def _build_service_specs(
        cls,
        cleaned: str,
        package: str,
        qualified_to_id: dict[str, str],
        short_to_id: dict[str, str],
        imported_symbols: set[str],
        imported_short_map: dict[str, str],
        ambiguous_short: set[str],
    ) -> dict[str, ProtoServiceSpec]:
        services: dict[str, ProtoServiceSpec] = {}
        for svc_name, svc_body in cls._extract_named_blocks(cleaned, "service"):
            if svc_name in services:
                raise ValueError(f"Duplicate proto service declaration {svc_name!r}")
            methods: list[ProtoMethodSpec] = []
            seen_method_names: set[str] = set()
            for header, rpc_block in _iter_scope_items(svc_body):
                if rpc_block is not None:
                    _iter_scope_items(rpc_block)
                rpc_match = _PROTO_RPC_RE.search(header)
                if rpc_match is None:
                    continue
                m_name, c_stream, in_type, s_stream, out_type = rpc_match.groups()
                if m_name in seen_method_names:
                    raise ValueError(f"Duplicate RPC method {m_name!r} in service {svc_name!r}")
                seen_method_names.add(m_name)
                methods.append(
                    ProtoMethodSpec(
                        name=m_name,
                        input_type=_resolve_proto_type(
                            in_type,
                            package,
                            (),
                            qualified_to_id,
                            short_to_id,
                            imported_symbols=imported_symbols,
                            imported_short_map=imported_short_map,
                            ambiguous_short=ambiguous_short,
                        ),
                        output_type=_resolve_proto_type(
                            out_type,
                            package,
                            (),
                            qualified_to_id,
                            short_to_id,
                            imported_symbols=imported_symbols,
                            imported_short_map=imported_short_map,
                            ambiguous_short=ambiguous_short,
                        ),
                        client_streaming=bool(c_stream),
                        server_streaming=bool(s_stream),
                    )
                )
            services[svc_name] = ProtoServiceSpec(name=svc_name, methods=tuple(methods))
        return services

    @classmethod
    def _build_declared_and_routes(
        cls,
        *,
        package: str,
        messages: dict[str, ProtoMessageSpec],
        enums: dict[str, tuple[str, ...]],
        services: dict[str, ProtoServiceSpec],
        imported_messages: dict[str, ProtoMessageSpec],
        imported_enums: dict[str, tuple[str, ...]],
        source_file: Path,
    ) -> tuple[dict[str, ObjectType], list[RouteMetadata]]:
        all_messages: dict[str, ProtoMessageSpec] = {**imported_messages, **messages}
        all_enums: dict[str, tuple[str, ...]] = {**imported_enums, **enums}

        raw_declared_types: dict[str, ObjectType] = {}
        for msg_name, msg_spec in all_messages.items():
            ir_fields: dict[str, TypeNode] = {}
            opt_fields: set[str] = set()
            for f in msg_spec.fields:
                ir_fields[f.name] = cls._field_to_ir_node(f, all_messages, all_enums, raw_declared_types)
                if f.optional or f.oneof is not None:
                    opt_fields.add(f.name)
            raw_declared_types[msg_name] = ObjectType(name=msg_name, fields=ir_fields, optional_fields=opt_fields)

        resolved_cache: dict[str, ObjectType] = {}
        declared_types: dict[str, ObjectType] = {}
        for msg_name in messages:
            resolved_obj, _ = cls._resolve_object_type(msg_name, raw_declared_types, frozenset(), resolved_cache)
            declared_types[msg_name] = resolved_obj

        all_declared_for_routes: dict[str, ObjectType] = dict(declared_types)
        for msg_name in imported_messages:
            if msg_name not in all_declared_for_routes:
                resolved_obj, _ = cls._resolve_object_type(msg_name, raw_declared_types, frozenset(), resolved_cache)
                all_declared_for_routes[msg_name] = resolved_obj

        routes: list[RouteMetadata] = []
        for svc_name, svc in services.items():
            for method in svc.methods:
                in_obj: TypeNode = all_declared_for_routes.get(
                    method.input_type,
                    ObjectType(name=method.input_type, fields={}),
                )
                if method.client_streaming:
                    in_obj = StreamType(in_obj)
                out_obj: TypeNode = all_declared_for_routes.get(
                    method.output_type,
                    ObjectType(name=method.output_type, fields={}),
                )
                if method.server_streaming:
                    out_obj = StreamType(out_obj)
                snake_name = cls._to_snake_case(method.name)
                routes.append(
                    RouteMetadata(
                        operation_id=f"post.{package.replace('.', '_')}.{svc_name}.{snake_name}",
                        handler_fn=None,
                        source_file=source_file,
                        params={"body": in_obj},
                        return_type=out_obj,
                        path=f"/{package}.{svc_name}/{method.name}",
                        method="POST",
                        handler_name=snake_name,
                    )
                )
        return declared_types, routes

    @classmethod
    def parse(
        cls,
        proto_source: str | Path,
        *,
        imports: dict[str, ProtoSpec] | None = None,
    ) -> ProtoSpec:
        """Parse a .proto source string or file path into a ProtoSpec."""
        text = proto_source.read_text(encoding="utf-8") if isinstance(proto_source, Path) else str(proto_source)
        cleaned = _strip_proto_comments(text)
        package, parsed_imports = cls._parse_header(cleaned)
        imported_messages, imported_enums, _imported_enum_numbers, imported_short_map, ambiguous_short = (
            _resolve_proto_imports(tuple(parsed_imports), imports)
        )
        raw_messages, raw_enums = cls._collect_declarations(cleaned)
        qualified_to_id, short_to_id, enums, enum_numbers = cls._assign_type_ids(raw_messages, raw_enums)
        imported_symbols = set(imported_messages) | set(imported_enums)
        messages = cls._build_message_specs(
            raw_messages, package, qualified_to_id, short_to_id, imported_symbols, imported_short_map, ambiguous_short
        )
        services = cls._build_service_specs(
            cleaned, package, qualified_to_id, short_to_id, imported_symbols, imported_short_map, ambiguous_short
        )
        declared_types, routes = cls._build_declared_and_routes(
            package=package,
            messages=messages,
            enums=enums,
            services=services,
            imported_messages=imported_messages,
            imported_enums=imported_enums,
            source_file=Path(proto_source) if isinstance(proto_source, Path) else Path("<proto>"),
        )
        return ProtoSpec(
            package=package,
            messages=messages,
            enums=enums,
            services=services,
            declared_types=declared_types,
            routes=routes,
            imports=tuple(parsed_imports),
            enum_numbers=enum_numbers,
        )

    @staticmethod
    def _extract_named_blocks(text: str, keyword_name: str) -> list[tuple[str, str]]:
        """Extract top-level balanced `{ ... }` blocks matching `<keyword_name> <Name> { ... }`."""
        pattern = re.compile(rf"^{re.escape(keyword_name)}\s+([A-Za-z_][A-Za-z0-9_]*)$")
        blocks: list[tuple[str, str]] = []
        for header, body in _iter_scope_items(text):
            if body is None:
                continue
            match = pattern.match(header)
            if match is not None:
                blocks.append((match.group(1), body))
        return blocks

    @classmethod
    def _resolve_object_type(
        cls,
        msg_name: str,
        declared_types: "Mapping[str, ObjectType]",
        resolving: frozenset[str],
        resolved_cache: dict[str, ObjectType],
    ) -> tuple[ObjectType, bool]:
        if msg_name in resolved_cache:
            return resolved_cache[msg_name], False
        obj_type = declared_types[msg_name]
        next_resolving = resolving | {msg_name}
        resolved_fields: dict[str, TypeNode] = {}
        hit_cycle = False
        for fname, fnode in obj_type.fields.items():
            resolved_field, field_cycle = cls._resolve_ir_node(
                fnode,
                declared_types,
                next_resolving,
                resolved_cache,
            )
            resolved_fields[fname] = resolved_field
            hit_cycle = hit_cycle or field_cycle
        resolved_obj = ObjectType(
            name=obj_type.name,
            fields=resolved_fields,
            optional_fields=obj_type.optional_fields,
        )
        if not hit_cycle:
            resolved_cache[msg_name] = resolved_obj
        return resolved_obj, hit_cycle

    @classmethod
    def _resolve_ir_node(
        cls,
        node: TypeNode,
        declared_types: "Mapping[str, ObjectType]",
        resolving: frozenset[str],
        resolved_cache: dict[str, ObjectType],
    ) -> tuple[TypeNode, bool]:
        if isinstance(node, NamedTypeRef):
            if node.name not in declared_types:
                return node, False
            if node.name in resolving:
                return node, True
            return cls._resolve_object_type(node.name, declared_types, resolving, resolved_cache)
        if isinstance(node, ObjectType):
            if node.name and node.name in declared_types:
                if node.name in resolving:
                    return NamedTypeRef(node.name), True
                return cls._resolve_object_type(node.name, declared_types, resolving, resolved_cache)
            resolved_fields: dict[str, TypeNode] = {}
            hit_cycle = False
            for fname, fnode in node.fields.items():
                resolved_field, field_cycle = cls._resolve_ir_node(
                    fnode,
                    declared_types,
                    resolving,
                    resolved_cache,
                )
                resolved_fields[fname] = resolved_field
                hit_cycle = hit_cycle or field_cycle
            return (
                ObjectType(name=node.name, fields=resolved_fields, optional_fields=node.optional_fields),
                hit_cycle,
            )
        if isinstance(node, ArrayType):
            resolved_item, hit_cycle = cls._resolve_ir_node(node.item, declared_types, resolving, resolved_cache)
            return ArrayType(resolved_item), hit_cycle
        if isinstance(node, UnionType):
            variants: list[TypeNode] = []
            hit_cycle = False
            for variant in node.variants:
                resolved_variant, variant_cycle = cls._resolve_ir_node(
                    variant,
                    declared_types,
                    resolving,
                    resolved_cache,
                )
                variants.append(resolved_variant)
                hit_cycle = hit_cycle or variant_cycle
            return UnionType(tuple(variants)), hit_cycle
        if isinstance(node, GenericType):
            params: list[TypeNode] = []
            hit_cycle = False
            for param in node.params:
                resolved_param, param_cycle = cls._resolve_ir_node(
                    param,
                    declared_types,
                    resolving,
                    resolved_cache,
                )
                params.append(resolved_param)
                hit_cycle = hit_cycle or param_cycle
            return GenericType(name=node.name, params=tuple(params)), hit_cycle
        return node, False

    @classmethod
    def _field_to_ir_node(
        cls,
        field: ProtoFieldSpec,
        messages: "Mapping[str, ProtoMessageSpec]",
        enums: "Mapping[str, tuple[str, ...]]",
        declared: "Mapping[str, ObjectType]",
    ) -> TypeNode:
        if field.map_value_type is not None:
            key_proto = field.map_key_type or field.proto_type
            key_prim = _PROTO_TO_PRIMITIVE.get(key_proto)
            if key_prim is None:
                msg = f"Unsupported proto map key type: {key_proto!r}"
                raise ValueError(msg)
            val_node = cls._scalar_or_ref_to_ir(field.map_value_type, messages, enums, declared)
            return GenericType(name="Record", params=(PrimitiveType(key_prim), val_node))
        base = cls._scalar_or_ref_to_ir(field.proto_type, messages, enums, declared)
        if field.repeated:
            return ArrayType(base)
        if field.optional or field.oneof is not None:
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
        msg = f"Unknown proto type reference: {proto_type!r}"
        raise ValueError(msg)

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

    @staticmethod
    def generate_spec(spec: ProtoSpec, *, rpc_space: bool = True) -> str:
        """Render a complete proto3 definition file from a ``ProtoSpec`` preserving imports, enum numbers, tags, oneof, maps, and streams."""
        blocks: list[str] = ['syntax = "proto3";']
        if spec.package:
            blocks.append(f"package {spec.package};")
        if spec.imports:
            blocks.append("\n".join(f'import "{imp}";' for imp in spec.imports))

        for enum_name, members in spec.enums.items():
            numbers = spec.enum_numbers.get(enum_name, {})
            enum_lines = [f"enum {enum_name} {{"]
            for idx, member in enumerate(members):
                num = numbers.get(member, idx)
                enum_lines.append(f"  {member} = {num};")
            enum_lines.append("}")
            blocks.append("\n".join(enum_lines))

        for msg_name, msg_spec in spec.messages.items():
            blocks.append(_render_proto_message_spec(msg_name, msg_spec))

        space = " " if rpc_space else ""
        for svc_name, svc in spec.services.items():
            seen_rpcs: set[str] = set()
            svc_lines = [f"service {svc_name} {{"]
            for method in svc.methods:
                if method.name in seen_rpcs:
                    msg = f"Duplicate RPC method {method.name!r} in service {svc_name!r}"
                    raise ValueError(msg)
                seen_rpcs.add(method.name)
                in_prefix = "stream " if method.client_streaming else ""
                out_prefix = "stream " if method.server_streaming else ""
                svc_lines.append(
                    f"  rpc {method.name}{space}({in_prefix}{method.input_type}) returns ({out_prefix}{method.output_type});"
                )
            svc_lines.append("}")
            blocks.append("\n".join(svc_lines))

        return "\n\n".join(blocks).strip() + "\n"

    def generate(self, routes: "Iterable[RouteMetadata]") -> str:
        """Render a complete proto3 definition file from RouteMetadata."""
        route_list = list(routes)
        synthetic_messages: list[tuple[str, dict[str, TypeNode]]] = []
        methods: list[ProtoMethodSpec] = []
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
                msg = f"Duplicate RPC method name {rpc_name!r} in service {self.service_name!r}"
                raise ValueError(msg)
            seen_rpcs.add(rpc_name)

            is_stream_req = False
            if len(visible_fields) == 1:
                only_node = next(iter(visible_fields.values()))
                unwrapped_req = only_node.base if isinstance(only_node, AnnotatedType) else only_node
                if isinstance(unwrapped_req, StreamType):
                    is_stream_req = True
                    req_inner = unwrapped_req.item
                else:
                    req_inner = unwrapped_req
                if isinstance(req_inner, (ObjectType, NamedTypeRef)) and req_inner.name:
                    req_type = req_inner.name
                elif is_stream_req:
                    req_type = f"{rpc_name}Request"
                    synthetic_messages.append((req_type, {"item": req_inner}))
                else:
                    req_type = f"{rpc_name}Request"
                    synthetic_messages.append((req_type, visible_fields))
            else:
                req_type = f"{rpc_name}Request"
                synthetic_messages.append((req_type, visible_fields))

            unwrapped_ret = (
                route.return_type.base if isinstance(route.return_type, AnnotatedType) else route.return_type
            )
            is_stream_resp = isinstance(unwrapped_ret, StreamType)
            resp_node = unwrapped_ret.item if isinstance(unwrapped_ret, StreamType) else unwrapped_ret
            if isinstance(resp_node, (ObjectType, NamedTypeRef)) and resp_node.name:
                resp_type = resp_node.name
            elif isinstance(resp_node, PrimitiveType) and resp_node.kind == "null":
                resp_type = f"{rpc_name}Response"
                synthetic_messages.append((resp_type, {}))
            else:
                resp_type = f"{rpc_name}Response"
                synthetic_messages.append((resp_type, {"result": resp_node}))

            methods.append(
                ProtoMethodSpec(
                    name=rpc_name,
                    input_type=req_type,
                    output_type=resp_type,
                    client_streaming=is_stream_req,
                    server_streaming=is_stream_resp,
                )
            )

        messages: dict[str, ProtoMessageSpec] = {}
        for name in sorted(self._declared):
            messages[name] = self._build_message_spec(
                name, self._declared[name].fields, self._declared[name].optional_fields
            )
        for msg_name, msg_fields in synthetic_messages:
            if msg_name not in messages:
                messages[msg_name] = self._build_message_spec(msg_name, msg_fields, set())

        spec = ProtoSpec(
            package=self.package,
            messages=messages,
            enums={},
            services={self.service_name: ProtoServiceSpec(name=self.service_name, methods=tuple(methods))},
            declared_types=dict(self._declared),
            routes=[],
        )
        return self.generate_spec(spec, rpc_space=True)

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
    def parse_proto(
        proto_source: str | Path,
        *,
        imports: dict[str, ProtoSpec] | None = None,
    ) -> ProtoSpec:
        """Parse a .proto v3 schema into a ProtoSpec with ObjectType and RouteMetadata IR."""
        return ProtobufParser.parse(proto_source, imports=imports)

    @classmethod
    def load_runtime_types(
        cls,
        proto_source: str | Path,
        *,
        imports: dict[str, ProtoSpec] | None = None,
    ) -> dict[str, type[msgspec.Struct]]:
        """Dynamically construct msgspec.Struct classes from a .proto v3 schema.

        Messages with strictly flat scalar primitive fields and no oneof groups use ``gc=False``;
        messages containing repeated fields, maps, enums, oneof constraints, or nested message references
        retain ``gc=True``. Enums are instantiated as ``enum.StrEnum`` classes with ``__proto_numbers__``
        metadata and forward, imported, or cyclic message references are resolved in two passes.
        """
        spec = ProtobufParser.parse(proto_source, imports=imports)
        imported_messages, imported_enums, imported_enum_numbers, _, _ = _resolve_proto_imports(spec.imports, imports)

        all_enums: dict[str, tuple[str, ...]] = {**imported_enums, **spec.enums}
        all_enum_numbers: dict[str, dict[str, int]] = {**imported_enum_numbers, **spec.enum_numbers}
        all_messages: dict[str, ProtoMessageSpec] = {**imported_messages, **spec.messages}

        runtime_enums: dict[str, Any] = {}
        shared_ns: dict[str, Any] = {}
        enum_factory: Any = enum.StrEnum
        for enum_name, members in all_enums.items():
            py_enum_ident = _proto_type_to_py_ident(enum_name)
            enum_cls = enum_factory(py_enum_ident, {member: member for member in members})
            enum_cls.__proto_numbers__ = dict(all_enum_numbers.get(enum_name, {m: i for i, m in enumerate(members)}))
            runtime_enums[enum_name] = enum_cls
            shared_ns[py_enum_ident] = enum_cls

        created_all: dict[str, type[msgspec.Struct]] = {}
        deferred_fields: list[tuple[str, str, ProtoFieldSpec]] = []

        for msg_name, msg_spec in all_messages.items():
            py_msg_ident = _proto_type_to_py_ident(msg_name)
            fields_def: list[tuple[str, Any] | tuple[str, Any, Any]] = []
            required_fields: list[tuple[str, Any] | tuple[str, Any, Any]] = []
            optional_fields: list[tuple[str, Any, Any]] = []
            used_field_names: set[str] = set()
            oneof_groups: dict[str, list[str]] = {}

            for f in msg_spec.fields:
                py_name = _escape_python_field_name(f.name, used_field_names)
                renamed = py_name != f.name
                if f.oneof is not None:
                    oneof_groups.setdefault(f.oneof, []).append(py_name)

                if f.map_value_type is not None:
                    key_proto = f.map_key_type or f.proto_type
                    if key_proto not in _PROTO_TO_PYTHON_TYPE:
                        msg = f"Unsupported proto map key type: {key_proto!r}"
                        raise ValueError(msg)
                    key_py: Any = _PROTO_TO_PYTHON_TYPE[key_proto]
                    val_resolved, val_is_forward = cls._resolve_runtime_type_ref(
                        f.map_value_type,
                        created_all,
                        runtime_enums,
                        all_messages,
                    )
                    if val_is_forward:
                        key_str = _PROTO_TO_PYTHON_STR[key_proto]
                        dict_type: Any = f"dict[{key_str}, {_proto_type_to_py_ident(str(val_resolved))}]"
                        deferred_fields.append((msg_name, py_name, f))
                    else:
                        dict_type = dict.__class_getitem__((key_py, val_resolved))
                    map_default: Any = (
                        msgspec.field(default_factory=dict, name=f.name)
                        if renamed
                        else msgspec.field(default_factory=dict)
                    )
                    optional_fields.append((py_name, dict_type, map_default))
                    continue

                base_resolved, is_forward = cls._resolve_runtime_type_ref(
                    f.proto_type,
                    created_all,
                    runtime_enums,
                    all_messages,
                )
                if is_forward:
                    deferred_fields.append((msg_name, py_name, f))
                base_str = _proto_type_to_py_ident(str(base_resolved)) if is_forward else ""
                if f.optional or f.oneof is not None:
                    opt_type: Any = f"{base_str} | None" if is_forward else base_resolved | None
                    opt_default: Any = msgspec.field(default=None, name=f.name) if renamed else None
                    optional_fields.append((py_name, opt_type, opt_default))
                elif f.repeated:
                    list_type: Any = f"list[{base_str}]" if is_forward else list.__class_getitem__(base_resolved)
                    list_default: Any = (
                        msgspec.field(default_factory=list, name=f.name)
                        if renamed
                        else msgspec.field(default_factory=list)
                    )
                    optional_fields.append((py_name, list_type, list_default))
                elif renamed:
                    required_fields.append(
                        (py_name, base_str if is_forward else base_resolved, msgspec.field(name=f.name))
                    )
                else:
                    required_fields.append((py_name, base_str if is_forward else base_resolved))

            fields_def.extend(required_fields)
            fields_def.extend(optional_fields)
            bases: tuple[type[Any], ...] = (_make_oneof_base(oneof_groups),) if oneof_groups else ()

            use_gc_false = cls._is_flat_primitive_message(msg_spec) and not oneof_groups
            if use_gc_false:
                struct_cls = msgspec.defstruct(
                    py_msg_ident,
                    fields_def,
                    frozen=True,
                    gc=False,
                    namespace=shared_ns,
                )
            else:
                struct_cls = msgspec.defstruct(
                    py_msg_ident,
                    fields_def,
                    bases=bases or None,
                    frozen=True,
                    namespace=shared_ns,
                )
            created_all[msg_name] = struct_cls
            shared_ns[py_msg_ident] = struct_cls

        for msg_name, py_name, f in deferred_fields:
            target_cls = created_all[msg_name]
            if f.map_value_type is not None:
                key_proto = f.map_key_type or f.proto_type
                key_py = _PROTO_TO_PYTHON_TYPE[key_proto]
                val_py, _ = cls._resolve_runtime_type_ref(f.map_value_type, created_all, runtime_enums, all_messages)
                target_cls.__annotations__[py_name] = dict.__class_getitem__((key_py, val_py))
            else:
                base_py, _ = cls._resolve_runtime_type_ref(f.proto_type, created_all, runtime_enums, all_messages)
                if f.optional or f.oneof is not None:
                    target_cls.__annotations__[py_name] = base_py | None
                elif f.repeated:
                    target_cls.__annotations__[py_name] = list.__class_getitem__(base_py)
                else:
                    target_cls.__annotations__[py_name] = base_py

        return {msg_name: created_all[msg_name] for msg_name in spec.messages}

    @classmethod
    def generate_python_stubs(
        cls,
        proto_source: str | Path,
        *,
        imports: dict[str, ProtoSpec] | None = None,
    ) -> str:
        """Generate Python source code defining StrEnum types, msgspec.Struct classes, and a ProcedureRouter."""
        spec = ProtobufParser.parse(proto_source, imports=imports)
        imported_messages, imported_enums, _, _, _ = _resolve_proto_imports(spec.imports, imports)
        all_enums: dict[str, tuple[str, ...]] = {**imported_enums, **spec.enums}
        all_messages: dict[str, ProtoMessageSpec] = {**imported_messages, **spec.messages}

        has_streaming = any(
            m.client_streaming or m.server_streaming for svc in spec.services.values() for m in svc.methods
        )
        lines: list[str] = [
            '"""Generated by Vertebra ProtobufGenerator from .proto schema."""',
            "",
        ]
        if has_streaming:
            lines.append("from collections.abc import AsyncIterator")
        if all_enums:
            lines.append("import enum")
        if has_streaming or all_enums:
            lines.append("")
        lines.extend(
            [
                "import msgspec",
                "",
                "from vertebra.framework.routing.procedures import ProcedureRouter",
            ]
        )

        declared: set[str] = set()
        for enum_name, members in all_enums.items():
            py_enum_name = _proto_type_to_py_ident(enum_name)
            lines.append("")
            lines.append("")
            if any(keyword.iskeyword(member) for member in members):
                member_map = ", ".join(f"{member!r}: {member!r}" for member in members)
                lines.append(f"{py_enum_name} = enum.StrEnum({py_enum_name!r}, {{{member_map}}})")
            else:
                lines.append(f"class {py_enum_name}(enum.StrEnum):")
                if not members:
                    lines.append("    pass")
                else:
                    lines.extend(f"    {member} = {member!r}" for member in members)
            declared.add(py_enum_name)

        for msg_name, msg_spec in all_messages.items():
            py_msg_name = _proto_type_to_py_ident(msg_name)
            lines.append("")
            lines.append("")
            if cls._is_flat_primitive_message(msg_spec):
                lines.append(f"class {py_msg_name}(msgspec.Struct, frozen=True, gc=False):")
            else:
                lines.append(f"class {py_msg_name}(msgspec.Struct, frozen=True):")
            if not msg_spec.fields:
                declared.add(py_msg_name)
                lines.append("    pass")
                continue
            req_lines: list[str] = []
            opt_lines: list[str] = []
            used_field_names: set[str] = set()
            for field in msg_spec.fields:
                py_name = _escape_python_field_name(field.name, used_field_names)
                renamed = py_name != field.name
                raw_target = field.map_value_type or field.proto_type
                if (
                    raw_target not in _PROTO_TO_PYTHON_STR
                    and raw_target not in all_messages
                    and raw_target not in all_enums
                ):
                    msg = f"Unrepresentable proto type {raw_target!r} in Python stub generation"
                    raise ValueError(msg)
                annotation = (
                    _PROTO_TO_PYTHON_STR[raw_target]
                    if raw_target in _PROTO_TO_PYTHON_STR
                    else _proto_type_to_py_ident(raw_target)
                )
                is_optional_default = False
                default = ""
                if field.map_value_type is not None:
                    key_proto = field.map_key_type or field.proto_type
                    if key_proto not in _PROTO_TO_PYTHON_STR:
                        msg = f"Unrepresentable proto map key type {key_proto!r} in Python stub generation"
                        raise ValueError(msg)
                    key_annotation = _PROTO_TO_PYTHON_STR[key_proto]
                    annotation = f"dict[{key_annotation}, {annotation}]"
                    default = (
                        f" = msgspec.field(default_factory=dict, name={field.name!r})"
                        if renamed
                        else " = msgspec.field(default_factory=dict)"
                    )
                    is_optional_default = True
                elif field.repeated:
                    annotation = f"list[{annotation}]"
                    default = (
                        f" = msgspec.field(default_factory=list, name={field.name!r})"
                        if renamed
                        else " = msgspec.field(default_factory=list)"
                    )
                    is_optional_default = True
                elif field.optional or field.oneof is not None:
                    annotation = f"{annotation} | None"
                    default = f" = msgspec.field(default=None, name={field.name!r})" if renamed else " = None"
                    is_optional_default = True
                elif renamed:
                    default = f" = msgspec.field(name={field.name!r})"

                if raw_target not in _PROTO_TO_PYTHON_STR and _proto_type_to_py_ident(raw_target) not in declared:
                    annotation = repr(annotation)
                target = opt_lines if is_optional_default else req_lines
                target.append(f"    {py_name}: {annotation}{default}")
            declared.add(py_msg_name)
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
                in_ident = _proto_type_to_py_ident(method.input_type)
                out_ident = _proto_type_to_py_ident(method.output_type)
                in_ann = f"AsyncIterator[{in_ident}]" if method.client_streaming else in_ident
                out_ann = f"AsyncIterator[{out_ident}]" if method.server_streaming else out_ident
                lines.append(f'    @router.{dec}(name="{method.name}", input_type={in_ident}, output_type={out_ident})')
                lines.append(f"    async def {snake_m}(payload: {in_ann}) -> {out_ann}:")
                lines.append(f'        msg = "Unimplemented gRPC method {svc_name}.{method.name}"')
                lines.append("        raise NotImplementedError(msg)")
            lines.append("    return router")

        return "\n".join(lines) + "\n"

    @staticmethod
    def _is_flat_primitive_message(msg_spec: ProtoMessageSpec) -> bool:
        return all(
            not f.repeated and f.map_value_type is None and f.proto_type in _PROTO_TO_PYTHON_TYPE
            for f in msg_spec.fields
        )

    @staticmethod
    def _resolve_runtime_type_ref(
        proto_type: str,
        created: "Mapping[str, type[msgspec.Struct]]",
        runtime_enums: "Mapping[str, Any]",
        messages: "Mapping[str, ProtoMessageSpec]",
    ) -> tuple[Any, bool]:
        if proto_type in _PROTO_TO_PYTHON_TYPE:
            return _PROTO_TO_PYTHON_TYPE[proto_type], False
        if proto_type in runtime_enums:
            return runtime_enums[proto_type], False
        if proto_type in created:
            return created[proto_type], False
        if proto_type in messages:
            return proto_type, True
        msg = f"Unknown proto type {proto_type!r} in load_runtime_types"
        raise ValueError(msg)

    def _build_message_spec(
        self,
        name: str,
        fields: dict[str, TypeNode],
        optional_fields: set[str],
    ) -> ProtoMessageSpec:
        proto_fields: list[ProtoFieldSpec] = []
        next_tag = 1

        def _alloc_tag() -> int:
            nonlocal next_tag
            if PROTO_RESERVED_TAG_START <= next_tag <= PROTO_RESERVED_TAG_END:
                next_tag = PROTO_RESERVED_TAG_END + 1
            tag = next_tag
            next_tag += 1
            return tag

        for field_name, raw_node in fields.items():
            node = raw_node.base if isinstance(raw_node, AnnotatedType) else raw_node
            is_opt = field_name in optional_fields

            if isinstance(node, UnionType):
                non_null = [v for v in node.variants if not (isinstance(v, PrimitiveType) and v.kind == "null")]
                if len(non_null) == 1:
                    inner = non_null[0]
                    if isinstance(inner, ArrayType):
                        item_t = self._scalar_or_ref_proto_type(inner.item)
                        proto_fields.append(
                            ProtoFieldSpec(name=field_name, proto_type=item_t, number=_alloc_tag(), repeated=True)
                        )
                    elif isinstance(inner, GenericType) and inner.name == "Record" and len(inner.params) == 2:
                        k_t, v_t = self._map_proto_types(inner)
                        proto_fields.append(
                            ProtoFieldSpec(
                                name=field_name,
                                proto_type=k_t,
                                number=_alloc_tag(),
                                map_key_type=k_t,
                                map_value_type=v_t,
                            )
                        )
                    else:
                        proto_fields.append(
                            ProtoFieldSpec(
                                name=field_name,
                                proto_type=self._scalar_or_ref_proto_type(inner),
                                number=_alloc_tag(),
                                optional=True,
                            )
                        )
                    continue
                if len(non_null) > 1:
                    used_variant_names: set[str] = set()
                    for idx, variant in enumerate(non_null, start=1):
                        v_proto = self._scalar_or_ref_proto_type(variant)
                        suffix = snake_case(v_proto.rsplit(".", 1)[-1]) or f"v{idx}"
                        v_field_name = f"{field_name}_{suffix}"
                        while v_field_name in used_variant_names:
                            v_field_name = f"{v_field_name}_{idx}"
                        used_variant_names.add(v_field_name)
                        proto_fields.append(
                            ProtoFieldSpec(
                                name=v_field_name,
                                proto_type=v_proto,
                                number=_alloc_tag(),
                                optional=True,
                                oneof=field_name,
                            )
                        )
                    continue
                msg = f"Unrepresentable empty/null-only union for proto field {field_name!r}"
                raise ValueError(msg)

            if isinstance(node, GenericType) and node.name == "Record" and len(node.params) == 2:
                k_t, v_t = self._map_proto_types(node)
                proto_fields.append(
                    ProtoFieldSpec(
                        name=field_name,
                        proto_type=k_t,
                        number=_alloc_tag(),
                        map_key_type=k_t,
                        map_value_type=v_t,
                    )
                )
            elif isinstance(node, ArrayType):
                item_t = self._scalar_or_ref_proto_type(node.item)
                proto_fields.append(
                    ProtoFieldSpec(name=field_name, proto_type=item_t, number=_alloc_tag(), repeated=True)
                )
            else:
                proto_fields.append(
                    ProtoFieldSpec(
                        name=field_name,
                        proto_type=self._scalar_or_ref_proto_type(node),
                        number=_alloc_tag(),
                        optional=is_opt,
                    )
                )

        return ProtoMessageSpec(name=name, fields=tuple(proto_fields))

    def _map_proto_types(self, node: GenericType) -> tuple[str, str]:
        key_proto = self._scalar_or_ref_proto_type(node.params[0])
        if key_proto not in VALID_PROTO_MAP_KEYS:
            msg = f"Illegal proto3 map key type: {key_proto!r}"
            raise ValueError(msg)
        val_proto = self._scalar_or_ref_proto_type(node.params[1])
        return key_proto, val_proto

    def _scalar_or_ref_proto_type(self, node: TypeNode) -> str:
        if isinstance(node, AnnotatedType):
            return self._scalar_or_ref_proto_type(node.base)
        if isinstance(node, ObjectType) and node.name:
            return node.name
        if isinstance(node, NamedTypeRef) and node.name:
            return node.name
        if isinstance(node, PrimitiveType):
            return self._primitive_to_proto(node.kind, node.format)
        if isinstance(node, LiteralType):
            if isinstance(node.value, bool):
                return "bool"
            if isinstance(node.value, int):
                return "int64"
            if isinstance(node.value, str):
                return "string"
        if isinstance(node, (UnknownType, RawType, GenericType, ArrayType, StreamType)):
            msg = f"Unrepresentable type node {node!r} in Protobuf schema generation"
            raise ValueError(msg)
        msg = f"Unrepresentable type node {node!r} in Protobuf schema generation"
        raise ValueError(msg)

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
        if kind in mapping:
            return mapping[kind]
        msg = f"Unrepresentable primitive kind {kind!r} in Protobuf schema generation"
        raise ValueError(msg)

    @staticmethod
    def _to_pascal_case(identifier: str) -> str:
        return pascalize(identifier)


class _RawProtoField(msgspec.Struct, frozen=True, gc=False):
    name: str
    raw_type: str
    number: int
    repeated: bool = False
    optional: bool = False
    map_value_raw_type: str | None = None
    oneof: str | None = None


class _RawProtoEnum(msgspec.Struct, frozen=True):
    short_name: str
    scope_path: tuple[str, ...]
    members: tuple[str, ...]
    numbers: dict[str, int] = msgspec.field(default_factory=dict)


class _RawProtoMessage(msgspec.Struct, frozen=True, gc=False):
    short_name: str
    scope_path: tuple[str, ...]
    fields: tuple[_RawProtoField, ...]


def _proto_type_to_py_ident(proto_type: str) -> str:
    """Convert a potentially qualified proto type name into a valid Python identifier."""
    cleaned = proto_type.lstrip(".").replace(".", "_")
    return f"{cleaned}_" if keyword.iskeyword(cleaned) else cleaned


def _make_oneof_base(oneof_groups: dict[str, list[str]]) -> type[msgspec.Struct]:
    """Create a frozen ``msgspec.Struct`` base class whose ``__post_init__`` enforces oneof exclusivity."""
    frozen_groups = tuple((group, tuple(fields)) for group, fields in oneof_groups.items())

    class _OneofValidatedStruct(msgspec.Struct, frozen=True):
        def __post_init__(self) -> None:
            for group_name, field_names in frozen_groups:
                active = [fname for fname in field_names if getattr(self, fname) is not None]
                if len(active) > 1:
                    msg = (
                        f"Conflicting oneof group {group_name!r}: "
                        f"multiple fields set simultaneously ({', '.join(active)})"
                    )
                    raise ValueError(msg)

    return _OneofValidatedStruct


def _render_proto_message_spec(msg_name: str, msg_spec: ProtoMessageSpec) -> str:
    """Render a ``ProtoMessageSpec`` into a proto3 ``message`` block preserving tags, maps, and oneof groups."""
    lines = [f"message {msg_name} {{"]
    rendered_oneofs: set[str] = set()
    oneof_members: dict[str, list[ProtoFieldSpec]] = {}
    for field in msg_spec.fields:
        if field.oneof is not None:
            oneof_members.setdefault(field.oneof, []).append(field)

    for field in msg_spec.fields:
        if field.oneof is not None:
            if field.oneof in rendered_oneofs:
                continue
            rendered_oneofs.add(field.oneof)
            lines.append(f"  oneof {field.oneof} {{")
            lines.extend(
                f"    {member.proto_type} {member.name} = {member.number};" for member in oneof_members[field.oneof]
            )
            lines.append("  }")
        elif field.map_value_type is not None:
            key_t = field.map_key_type or field.proto_type
            lines.append(f"  map<{key_t}, {field.map_value_type}> {field.name} = {field.number};")
        elif field.repeated:
            lines.append(f"  repeated {field.proto_type} {field.name} = {field.number};")
        elif field.optional:
            lines.append(f"  optional {field.proto_type} {field.name} = {field.number};")
        else:
            lines.append(f"  {field.proto_type} {field.name} = {field.number};")
    lines.append("}")
    return "\n".join(lines)


def _builtin_empty_spec() -> ProtoSpec:
    """Return the built-in ``google/protobuf/empty.proto`` specification."""
    empty_msg = ProtoMessageSpec(name="Empty", fields=())
    return ProtoSpec(
        package="google.protobuf",
        messages={"Empty": empty_msg},
        enums={},
        services={},
        declared_types={"Empty": ObjectType(name="Empty", fields={})},
        routes=[],
    )


def _resolve_proto_imports(
    import_paths: tuple[str, ...],
    supplied_imports: dict[str, ProtoSpec] | None,
) -> tuple[
    dict[str, ProtoMessageSpec],
    dict[str, tuple[str, ...]],
    dict[str, dict[str, int]],
    dict[str, str],
    set[str],
]:
    """Resolve supplied and built-in proto imports, detecting missing imports, cycles, and ambiguous symbols."""
    available: dict[str, ProtoSpec] = dict(supplied_imports) if supplied_imports is not None else {}
    available.setdefault(_BUILTIN_EMPTY_IMPORT, _builtin_empty_spec())

    visiting: list[str] = []
    visited: set[str] = set()
    ordered_specs: list[ProtoSpec] = []

    def _visit(path: str) -> None:
        if path in visiting:
            cycle = " -> ".join([*visiting[visiting.index(path) :], path])
            msg = f"Cyclic proto import detected: {cycle}"
            raise ValueError(msg)
        if path in visited:
            return
        spec = available.get(path)
        if spec is None:
            msg = f"Missing proto import: {path!r}"
            raise ValueError(msg)
        visiting.append(path)
        for child_imp in spec.imports:
            _visit(child_imp)
        visiting.pop()
        visited.add(path)
        ordered_specs.append(spec)

    for imp in import_paths:
        _visit(imp)

    imported_messages: dict[str, ProtoMessageSpec] = {}
    imported_enums: dict[str, tuple[str, ...]] = {}
    imported_enum_numbers: dict[str, dict[str, int]] = {}
    short_to_qualified: dict[str, str] = {}
    ambiguous_short: set[str] = set()

    def _register_short(short: str, qualified: str) -> None:
        if short in ambiguous_short:
            return
        existing = short_to_qualified.get(short)
        if existing is not None and existing != qualified:
            short_to_qualified.pop(short, None)
            ambiguous_short.add(short)
        else:
            short_to_qualified[short] = qualified

    for imp_spec in ordered_specs:
        pkg = imp_spec.package
        for msg_name, msg_spec in imp_spec.messages.items():
            qname = f"{pkg}.{msg_name}" if pkg and "." not in msg_name else msg_name
            remapped_fields: list[ProtoFieldSpec] = []
            for f in msg_spec.fields:
                if f.map_value_type is not None:
                    val_t = f.map_value_type
                    if (
                        pkg
                        and val_t not in _PROTO_TO_PRIMITIVE
                        and "." not in val_t
                        and (val_t in imp_spec.messages or val_t in imp_spec.enums)
                    ):
                        val_t = f"{pkg}.{val_t}"
                    remapped_fields.append(msgspec.structs.replace(f, map_value_type=val_t))
                else:
                    pt = f.proto_type
                    if (
                        pkg
                        and pt not in _PROTO_TO_PRIMITIVE
                        and "." not in pt
                        and (pt in imp_spec.messages or pt in imp_spec.enums)
                    ):
                        pt = f"{pkg}.{pt}"
                    remapped_fields.append(msgspec.structs.replace(f, proto_type=pt))
            imported_messages[qname] = ProtoMessageSpec(name=qname, fields=tuple(remapped_fields))
            _register_short(msg_name.rsplit(".", 1)[-1], qname)
        for enum_name, members in imp_spec.enums.items():
            qname = f"{pkg}.{enum_name}" if pkg and "." not in enum_name else enum_name
            imported_enums[qname] = members
            imported_enum_numbers[qname] = dict(
                imp_spec.enum_numbers.get(enum_name, {m: i for i, m in enumerate(members)})
            )
            _register_short(enum_name.rsplit(".", 1)[-1], qname)

    return imported_messages, imported_enums, imported_enum_numbers, short_to_qualified, ambiguous_short


def _validate_proto_tag(tag: int, context: str) -> None:
    """Validate that a proto3 field number is positive, within max range, and not in 19000..19999."""
    if tag < 1 or tag > PROTO_MAX_TAG:
        msg = f"Invalid proto3 field tag {tag} in {context}: must be between 1 and {PROTO_MAX_TAG}"
        raise ValueError(msg)
    if PROTO_RESERVED_TAG_START <= tag <= PROTO_RESERVED_TAG_END:
        msg = f"Illegal proto3 reserved field tag {tag} in {context} (19000..19999 is reserved)"
        raise ValueError(msg)


def _parse_reserved_statement(stmt: str, reserved_ranges: list[tuple[int, int]], reserved_names: set[str]) -> None:
    """Parse a proto3 ``reserved`` statement into tag ranges or reserved field names."""
    match = _PROTO_RESERVED_STMT_RE.match(stmt)
    if match is None:
        return
    body = match.group(1)
    for part in body.split(","):
        token = part.strip()
        if not token:
            continue
        if (token.startswith('"') and token.endswith('"')) or (token.startswith("'") and token.endswith("'")):
            reserved_names.add(token[1:-1])
            continue
        if " to " in token:
            start_s, end_s = token.split(" to ", 1)
            start_v = int(start_s.strip())
            end_s_clean = end_s.strip()
            end_v = PROTO_MAX_TAG if end_s_clean == "max" else int(end_s_clean)
            if end_v < start_v:
                msg = f"Invalid reserved range {token!r}"
                raise ValueError(msg)
            reserved_ranges.append((start_v, end_v))
        else:
            val = int(token)
            reserved_ranges.append((val, val))


def _escape_python_field_name(field_name: str, used_names: set[str]) -> str:
    """Return a non-keyword Python identifier for ``field_name`` avoiding collisions in ``used_names``."""
    candidate = f"{field_name}_" if keyword.iskeyword(field_name) else field_name
    while candidate in used_names:
        candidate = f"{candidate}_"
    used_names.add(candidate)
    return candidate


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


def _parse_enum_body_with_numbers(body: str) -> tuple[tuple[str, ...], dict[str, int]]:
    """Extract enum member identifiers and signed integer values from a comment-stripped enum block body."""
    members: list[str] = []
    numbers: dict[str, int] = {}
    for stmt, block_body in _iter_scope_items(body):
        if block_body is not None or _PROTO_SKIP_STMT_RE.match(stmt):
            continue
        enum_match = _PROTO_ENUM_MEMBER_RE.match(stmt)
        if enum_match is not None:
            member_name, raw_val = enum_match.groups()
            if member_name in numbers:
                msg = f"Duplicate enum member {member_name!r}"
                raise ValueError(msg)
            members.append(member_name)
            numbers[member_name] = int(raw_val)
    return tuple(members), numbers


def _parse_field_statement(
    stmt: str,
    *,
    force_optional: bool = False,
    oneof_name: str | None = None,
    context: str = "message",
) -> _RawProtoField | None:
    """Parse a field or map declaration statement inside a message or oneof block."""
    if not stmt or _PROTO_SKIP_STMT_RE.match(stmt):
        return None
    map_m = _PROTO_MAP_FIELD_RE.match(stmt)
    if map_m:
        if oneof_name is not None:
            msg = f"Map field is not allowed inside oneof {oneof_name!r} in {context}"
            raise ValueError(msg)
        key_t, val_t, fname, fnum = map_m.groups()
        if key_t not in VALID_PROTO_MAP_KEYS:
            msg = f"Illegal proto3 map key type {key_t!r} for field {fname!r} in {context}"
            raise ValueError(msg)
        tag = int(fnum)
        _validate_proto_tag(tag, f"{context}.{fname}")
        return _RawProtoField(
            name=fname,
            raw_type=key_t,
            number=tag,
            optional=force_optional,
            map_value_raw_type=val_t,
            oneof=oneof_name,
        )
    field_m = _PROTO_FIELD_RE.match(stmt)
    if field_m:
        qualifier, ftype, fname, fnum = field_m.groups()
        if oneof_name is not None and qualifier in ("repeated", "optional"):
            msg = f"Qualifier {qualifier!r} is not allowed inside oneof {oneof_name!r} in {context}"
            raise ValueError(msg)
        tag = int(fnum)
        _validate_proto_tag(tag, f"{context}.{fname}")
        return _RawProtoField(
            name=fname,
            raw_type=ftype,
            number=tag,
            repeated=(qualifier == "repeated"),
            optional=force_optional or (qualifier == "optional"),
            oneof=oneof_name,
        )
    if oneof_name is not None:
        msg = f"Malformed statement {stmt!r} inside oneof {oneof_name!r} in {context}"
        raise ValueError(msg)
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
    scope_label = ".".join(child_scope)
    fields: list[_RawProtoField] = []
    reserved_ranges: list[tuple[int, int]] = []
    reserved_names: set[str] = set()
    seen_nested_names: set[str] = set()
    seen_oneof_names: set[str] = set()

    for header, block_body in _iter_scope_items(body):
        if block_body is None:
            if _PROTO_RESERVED_STMT_RE.match(header):
                _parse_reserved_statement(header, reserved_ranges, reserved_names)
                continue
            parsed_field = _parse_field_statement(header, context=scope_label)
            if parsed_field is not None:
                fields.append(parsed_field)
            continue

        block_match = _PROTO_BLOCK_HEADER_RE.match(header)
        if block_match is None:
            _iter_scope_items(block_body)
            continue

        kw, block_name = block_match.groups()
        if kw == "message":
            if block_name in seen_nested_names:
                msg = f"Duplicate nested declaration {block_name!r} in message {scope_label!r}"
                raise ValueError(msg)
            seen_nested_names.add(block_name)
            _collect_message_definitions(block_name, block_body, child_scope, raw_messages, raw_enums)
        elif kw == "enum":
            if block_name in seen_nested_names:
                msg = f"Duplicate nested declaration {block_name!r} in message {scope_label!r}"
                raise ValueError(msg)
            seen_nested_names.add(block_name)
            members, member_numbers = _parse_enum_body_with_numbers(block_body)
            raw_enums.append(
                _RawProtoEnum(
                    short_name=block_name,
                    scope_path=child_scope,
                    members=members,
                    numbers=member_numbers,
                )
            )
        elif kw == "oneof":
            if block_name in seen_oneof_names:
                msg = f"Duplicate oneof group {block_name!r} in message {scope_label!r}"
                raise ValueError(msg)
            seen_oneof_names.add(block_name)
            oneof_count = 0
            for oneof_stmt, oneof_sub_body in _iter_scope_items(block_body):
                if oneof_sub_body is not None:
                    msg = f"Unexpected nested block {oneof_stmt!r} inside oneof {block_name!r} in {scope_label!r}"
                    raise ValueError(msg)
                oneof_field = _parse_field_statement(
                    oneof_stmt,
                    force_optional=True,
                    oneof_name=block_name,
                    context=scope_label,
                )
                if oneof_field is not None:
                    fields.append(oneof_field)
                    oneof_count += 1
            if oneof_count == 0:
                msg = f"Empty oneof group {block_name!r} in message {scope_label!r}"
                raise ValueError(msg)

    seen_field_names: set[str] = set()
    seen_field_tags: set[int] = set()
    for fld in fields:
        if fld.name in seen_field_names:
            msg = f"Duplicate field name {fld.name!r} in message {scope_label!r}"
            raise ValueError(msg)
        if fld.name in reserved_names:
            msg = f"Field {fld.name!r} uses reserved name in message {scope_label!r}"
            raise ValueError(msg)
        if fld.number in seen_field_tags:
            msg = f"Duplicate field tag {fld.number} in message {scope_label!r}"
            raise ValueError(msg)
        for lo, hi in reserved_ranges:
            if lo <= fld.number <= hi:
                msg = f"Field {fld.name!r} uses reserved tag {fld.number} in message {scope_label!r}"
                raise ValueError(msg)
        seen_field_names.add(fld.name)
        seen_field_tags.add(fld.number)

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
    *,
    imported_symbols: set[str] | frozenset[str] = frozenset(),
    imported_short_map: "Mapping[str, str] | None" = None,
    ambiguous_short: set[str] | frozenset[str] = frozenset(),
) -> str:
    """Resolve a proto type reference from current_scope to its registered identifier or qualified imported symbol."""
    if raw_type in _PROTO_TO_PRIMITIVE:
        return raw_type
    cleaned = raw_type.lstrip(".")
    if cleaned in imported_symbols:
        return cleaned
    stripped_pkg = cleaned
    if package and cleaned.startswith(f"{package}."):
        stripped_pkg = cleaned[len(package) + 1 :]
    for depth in range(len(current_scope), -1, -1):
        candidate = ".".join((*current_scope[:depth], stripped_pkg))
        if candidate in qualified_to_id:
            return qualified_to_id[candidate]
    if "." not in stripped_pkg:
        if stripped_pkg in short_to_id:
            return short_to_id[stripped_pkg]
        if stripped_pkg in ambiguous_short:
            msg = f"Ambiguous proto symbol {raw_type!r}: qualify with package name"
            raise ValueError(msg)
        if imported_short_map is not None and stripped_pkg in imported_short_map:
            return imported_short_map[stripped_pkg]
    msg = f"Unknown proto type reference: {raw_type!r}"
    raise ValueError(msg)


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
