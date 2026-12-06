"""Protobuf v3 schema generator for msgspec.Struct types and GrpcServiceRegistry definitions."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import msgspec
import msgspec.inspect

from vertebra.extensions.grpc.status import GrpcMethodKind

if TYPE_CHECKING:
    from vertebra.extensions.grpc.registry import GrpcServiceRegistry
    from vertebra.extensions.grpc.status import GrpcMethodSpec

__all__ = ("ProtobufSchemaGenerator",)


class ProtobufSchemaGenerator:
    """Convert msgspec.Struct types and GrpcServiceRegistry definitions into .proto v3 schemas."""

    __slots__ = ("_package", "_sort_fields")

    def __init__(self, *, package: str = "vertebra", sort_fields: bool = False) -> None:
        self._package = package
        self._sort_fields = sort_fields

    def generate_from_registry(self, registry: GrpcServiceRegistry) -> str:
        """Render a complete .proto v3 file from all methods registered in GrpcServiceRegistry."""
        lines: list[str] = ['syntax = "proto3";', "", f"package {self._package};", ""]
        seen_structs: dict[str, str] = {}
        services: dict[str, list[GrpcMethodSpec]] = {}

        for spec in registry.methods.values():
            self._collect_struct_definitions(spec.input_type, seen_structs)
            self._collect_struct_definitions(spec.output_type, seen_structs)
            services.setdefault(spec.service, []).append(spec)

        for msg_def in seen_structs.values():
            lines.append(msg_def)
            lines.append("")

        for service_name, specs in services.items():
            lines.append(f"service {service_name} {{")
            for spec in specs:
                in_stream = (
                    "stream " if spec.kind in (GrpcMethodKind.CLIENT_STREAMING, GrpcMethodKind.BIDI_STREAMING) else ""
                )
                out_stream = (
                    "stream " if spec.kind in (GrpcMethodKind.SERVER_STREAMING, GrpcMethodKind.BIDI_STREAMING) else ""
                )
                lines.append(
                    f"  rpc {spec.method_name}({in_stream}{spec.input_type.__name__}) "
                    f"returns ({out_stream}{spec.output_type.__name__});"
                )
            lines.append("}")
            lines.append("")

        return "\n".join(lines).rstrip() + "\n"

    def render_struct_message(self, struct_cls: type[msgspec.Struct]) -> str:
        """Render a single msgspec.Struct subclass as a deterministic proto3 message block."""
        seen: dict[str, str] = {}
        self._collect_struct_definitions(struct_cls, seen)
        return seen[struct_cls.__name__]

    def _collect_struct_definitions(
        self,
        struct_cls: type[Any],
        seen: dict[str, str],
    ) -> None:
        """Recursively collect proto3 message definitions for struct_cls and any nested Struct fields."""
        if not (isinstance(struct_cls, type) and issubclass(struct_cls, msgspec.Struct)):
            return
        if struct_cls.__name__ in seen:
            return

        info = msgspec.inspect.type_info(struct_cls)
        if not isinstance(info, msgspec.inspect.StructType):
            return

        for fld in info.fields:
            self._discover_nested_structs(fld.type, seen)

        lines: list[str] = [f"message {struct_cls.__name__} {{"]
        ordered_fields = sorted(info.fields, key=lambda f: f.name) if self._sort_fields else list(info.fields)
        for index, fld in enumerate(ordered_fields, start=1):
            field_decl = self._format_field_declaration(fld.name, fld.type, index)
            lines.append(f"  {field_decl};")
        lines.append("}")
        seen[struct_cls.__name__] = "\n".join(lines)

    def _discover_nested_structs(
        self,
        type_info: msgspec.inspect.Type,
        seen: dict[str, str],
    ) -> None:
        """Traverse msgspec.inspect.Type nodes to register nested StructType dependencies first."""
        if isinstance(type_info, msgspec.inspect.StructType):
            self._collect_struct_definitions(type_info.cls, seen)
        elif isinstance(
            type_info,
            msgspec.inspect.ListType | msgspec.inspect.SetType | msgspec.inspect.FrozenSetType,
        ):
            self._discover_nested_structs(type_info.item_type, seen)
        elif isinstance(type_info, msgspec.inspect.DictType):
            self._discover_nested_structs(type_info.value_type, seen)
        elif isinstance(type_info, msgspec.inspect.UnionType):
            for member in type_info.types:
                self._discover_nested_structs(member, seen)

    def _format_field_declaration(
        self,
        field_name: str,
        type_info: msgspec.inspect.Type,
        field_number: int,
    ) -> str:
        """Format a single proto3 message field line with repeated, optional, or map qualifiers."""
        if isinstance(
            type_info,
            msgspec.inspect.ListType | msgspec.inspect.SetType | msgspec.inspect.FrozenSetType,
        ):
            item_proto = self._scalar_or_message_type(type_info.item_type)
            return f"repeated {item_proto} {field_name} = {field_number}"

        if isinstance(type_info, msgspec.inspect.DictType):
            key_proto = self._scalar_or_message_type(type_info.key_type)
            val_proto = self._scalar_or_message_type(type_info.value_type)
            return f"map<{key_proto}, {val_proto}> {field_name} = {field_number}"

        if isinstance(type_info, msgspec.inspect.UnionType):
            non_none = [t for t in type_info.types if not isinstance(t, msgspec.inspect.NoneType)]
            has_none = any(isinstance(t, msgspec.inspect.NoneType) for t in type_info.types)
            if len(non_none) == 1 and has_none:
                inner_proto = self._scalar_or_message_type(non_none[0])
                return f"optional {inner_proto} {field_name} = {field_number}"

        proto_type = self._scalar_or_message_type(type_info)
        return f"{proto_type} {field_name} = {field_number}"

    def _scalar_or_message_type(self, type_info: msgspec.inspect.Type) -> str:
        """Map a msgspec.inspect.Type node to its proto3 scalar or message type name."""
        if isinstance(type_info, msgspec.inspect.IntType):
            return "int64"
        if isinstance(type_info, msgspec.inspect.FloatType):
            return "double"
        if isinstance(type_info, msgspec.inspect.StrType | msgspec.inspect.UUIDType):
            return "string"
        if isinstance(type_info, msgspec.inspect.BoolType):
            return "bool"
        if isinstance(type_info, msgspec.inspect.BytesType | msgspec.inspect.ByteArrayType):
            return "bytes"
        if isinstance(type_info, msgspec.inspect.StructType):
            return type_info.cls.__name__
        return "bytes"
