"""Protobuf v3 schema generator for msgspec.Struct types and GrpcServiceRegistry definitions."""

import datetime
import decimal
import enum
import re
import typing
import uuid
from collections import Counter
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

import msgspec
import msgspec.inspect
from msgspec.inspect import is_struct_type

from vertebra.build.codegen.protobuf import (
    _PROTO_MAX_TAG,
    _PROTO_RESERVED_TAG_END,
    _PROTO_RESERVED_TAG_START,
    _VALID_PROTO_MAP_KEYS,
    ProtobufGenerator,
    ProtoFieldSpec,
    ProtoMessageSpec,
    ProtoMethodSpec,
    ProtoServiceSpec,
    ProtoSpec,
)
from vertebra.extensions.grpc.status import GrpcMethodKind
from vertebra.utils.text import snake_case

if TYPE_CHECKING:
    from vertebra.extensions.grpc.registry import GrpcServiceRegistry
    from vertebra.extensions.grpc.status import GrpcMethodSpec

__all__ = ("ProtobufSchemaGenerator",)

_EMPTY_IMPORT = "google/protobuf/empty.proto"
_TIMESTAMP_IMPORT = "google/protobuf/timestamp.proto"
_IDENT_CLEAN_RE = re.compile(r"[^A-Za-z0-9_]+")


class ProtobufSchemaGenerator:
    """Convert msgspec.Struct types and GrpcServiceRegistry definitions into .proto v3 schemas."""

    __slots__ = ("_package", "_sort_fields")

    def __init__(self, *, package: str = "vertebra", sort_fields: bool = False) -> None:
        self._package = package
        self._sort_fields = sort_fields

    def generate_from_registry(self, registry: "GrpcServiceRegistry") -> str:
        """Render a complete .proto v3 file from all methods registered in GrpcServiceRegistry."""
        root_structs: list[type[Any]] = []
        services_by_name: dict[str, list[GrpcMethodSpec]] = {}

        for spec in registry.methods.values():
            root_structs.append(spec.input_type)
            root_structs.append(spec.output_type)
            services_by_name.setdefault(spec.service, []).append(spec)

        proto_spec = self._build_proto_spec(root_structs, services_by_name=services_by_name)
        return ProtobufGenerator.generate_spec(proto_spec, rpc_space=False)

    def render_struct_message(self, struct_cls: type[msgspec.Struct]) -> str:
        """Render a msgspec.Struct subclass and its reachable dependencies as a proto3 schema via ProtoSpec."""
        proto_spec = self._build_proto_spec([struct_cls], services_by_name={})
        return ProtobufGenerator.generate_spec(proto_spec, rpc_space=False)

    def _build_proto_spec(
        self,
        root_structs: list[type[Any]],
        *,
        services_by_name: dict[str, list["GrpcMethodSpec"]],
    ) -> ProtoSpec:
        """Discover reachable Struct/IntEnum dependencies, allocate names/tags, and assemble a ProtoSpec."""
        discovered_structs: list[type[Any]] = []
        discovered_enums: list[type[enum.IntEnum]] = []
        seen_types: set[type[Any]] = set()
        imports_list: list[str] = []

        def _add_import(path: str) -> None:
            if path not in imports_list:
                imports_list.append(path)

        def _is_empty_struct(cls: type[Any]) -> bool:
            if not is_struct_type(cls):
                return False
            info = msgspec.inspect.type_info(cls)
            return isinstance(info, msgspec.inspect.StructType) and len(info.fields) == 0

        def _walk_type(tp: Any) -> None:
            tp = _unwrap_annotated(tp)
            if tp is Any or tp is object:
                msg = "Unrepresentable type Any in Protobuf schema"
                raise ValueError(msg)
            if tp is datetime.datetime:
                _add_import(_TIMESTAMP_IMPORT)
                return
            if isinstance(tp, type) and issubclass(tp, enum.IntEnum):
                if tp not in seen_types:
                    seen_types.add(tp)
                    discovered_enums.append(tp)
                return
            if isinstance(tp, type) and is_struct_type(tp):
                if _is_empty_struct(tp):
                    _add_import(_EMPTY_IMPORT)
                    return
                if tp in seen_types:
                    return
                seen_types.add(tp)
                hints = _get_struct_hints(tp)
                info = msgspec.inspect.type_info(tp)
                if isinstance(info, msgspec.inspect.StructType):
                    for fld in info.fields:
                        raw_hint = hints.get(fld.name, fld.type)
                        _walk_field_hint(raw_hint, fld.type)
                discovered_structs.append(tp)
                return

        def _walk_field_hint(raw_hint: Any, inspected: msgspec.inspect.Type) -> None:
            unwrapped = _unwrap_annotated(raw_hint)
            if unwrapped is Any or isinstance(inspected, msgspec.inspect.AnyType):
                msg = "Unrepresentable type Any in Protobuf schema"
                raise ValueError(msg)
            if unwrapped is datetime.datetime or isinstance(inspected, msgspec.inspect.DateTimeType):
                _add_import(_TIMESTAMP_IMPORT)
                return
            if isinstance(unwrapped, type) and issubclass(unwrapped, enum.IntEnum):
                _walk_type(unwrapped)
                return
            if isinstance(unwrapped, type) and is_struct_type(unwrapped):
                _walk_type(unwrapped)
                return
            if isinstance(inspected, msgspec.inspect.StructType):
                _walk_type(inspected.cls)
                return
            if isinstance(inspected, msgspec.inspect.EnumType) and issubclass(inspected.cls, enum.IntEnum):
                _walk_type(inspected.cls)
                return
            if isinstance(
                inspected,
                msgspec.inspect.ListType | msgspec.inspect.SetType | msgspec.inspect.FrozenSetType,
            ):
                args = typing.get_args(unwrapped)
                _walk_field_hint(
                    args[0]
                    if args
                    else Any
                    if isinstance(inspected.item_type, msgspec.inspect.AnyType)
                    else inspected.item_type,
                    inspected.item_type,
                )
                return
            if isinstance(inspected, msgspec.inspect.DictType):
                args = typing.get_args(unwrapped)
                val_hint = (
                    args[1]
                    if len(args) == 2
                    else (Any if isinstance(inspected.value_type, msgspec.inspect.AnyType) else inspected.value_type)
                )
                _walk_field_hint(val_hint, inspected.value_type)
                return
            if isinstance(inspected, msgspec.inspect.UnionType):
                hint_args = typing.get_args(unwrapped)
                non_none_inspected = [m for m in inspected.types if not isinstance(m, msgspec.inspect.NoneType)]
                non_none_hints = [a for a in hint_args if a is not type(None)]
                for idx, member in enumerate(non_none_inspected):
                    m_hint = non_none_hints[idx] if idx < len(non_none_hints) else member
                    _walk_field_hint(m_hint, member)
                return

        for root_cls in root_structs:
            _walk_type(root_cls)

        all_named_types: list[type[Any]] = [*discovered_enums, *discovered_structs]
        short_counts = Counter(t.__name__ for t in all_named_types)
        used_names: set[str] = set()
        type_names: dict[type[Any], str] = {}
        for cls in all_named_types:
            if short_counts[cls.__name__] == 1 and cls.__name__ not in used_names:
                proto_name = cls.__name__
            else:
                proto_name = _qualified_proto_name(cls, used_names)
            used_names.add(proto_name)
            type_names[cls] = proto_name

        enums: dict[str, tuple[str, ...]] = {}
        enum_numbers: dict[str, dict[str, int]] = {}
        for enum_cls in discovered_enums:
            enum_name = type_names[enum_cls]
            zero_member: str | None = None
            non_zero_members: list[str] = []
            numbers_map: dict[str, int] = {}
            for member in enum_cls:
                val = int(member.value)
                numbers_map[member.name] = val
                if val == 0 and zero_member is None:
                    zero_member = member.name
                else:
                    non_zero_members.append(member.name)
            if zero_member is None:
                msg = f"Proto3 enum {enum_cls.__name__!r} must define a zero (0) value"
                raise ValueError(msg)
            enums[enum_name] = (zero_member, *non_zero_members)
            enum_numbers[enum_name] = numbers_map

        messages: dict[str, ProtoMessageSpec] = {}
        for struct_cls in discovered_structs:
            msg_name = type_names[struct_cls]
            messages[msg_name] = self._build_message_spec(
                struct_cls,
                msg_name=msg_name,
                type_names=type_names,
                is_empty_struct=_is_empty_struct,
            )

        services: dict[str, ProtoServiceSpec] = {}
        for svc_name, specs in services_by_name.items():
            methods: list[ProtoMethodSpec] = []
            for spec in specs:
                in_name = "google.protobuf.Empty" if _is_empty_struct(spec.input_type) else type_names[spec.input_type]
                out_name = (
                    "google.protobuf.Empty" if _is_empty_struct(spec.output_type) else type_names[spec.output_type]
                )
                methods.append(
                    ProtoMethodSpec(
                        name=spec.method_name,
                        input_type=in_name,
                        output_type=out_name,
                        client_streaming=spec.kind in (GrpcMethodKind.CLIENT_STREAMING, GrpcMethodKind.BIDI_STREAMING),
                        server_streaming=spec.kind in (GrpcMethodKind.SERVER_STREAMING, GrpcMethodKind.BIDI_STREAMING),
                    )
                )
            services[svc_name] = ProtoServiceSpec(name=svc_name, methods=tuple(methods))

        return ProtoSpec(
            package=self._package,
            messages=messages,
            enums=enums,
            services=services,
            declared_types={},
            routes=[],
            imports=tuple(imports_list),
            enum_numbers=enum_numbers,
        )

    def _build_message_spec(
        self,
        struct_cls: type[Any],
        *,
        msg_name: str,
        type_names: Mapping[type[Any], str],
        is_empty_struct: Any,
    ) -> ProtoMessageSpec:
        info = msgspec.inspect.type_info(struct_cls)
        if not isinstance(info, msgspec.inspect.StructType):
            msg = f"Expected a msgspec.Struct subclass, got {struct_cls!r}"
            raise ValueError(msg)

        hints = _get_struct_hints(struct_cls)
        ordered_fields = sorted(info.fields, key=lambda f: f.name) if self._sort_fields else list(info.fields)

        explicit_tags: dict[str, int] = {}
        reserved_tags: set[int] = set()
        for fld in ordered_fields:
            raw_hint = hints.get(fld.name)
            tag = _extract_proto_tag(raw_hint, f"{msg_name}.{fld.name}")
            if tag is not None:
                if tag in reserved_tags:
                    msg = f"Duplicate proto_tag {tag} on message {msg_name!r}"
                    raise ValueError(msg)
                explicit_tags[fld.name] = tag
                reserved_tags.add(tag)

        next_tag = 1

        def _alloc_tag() -> int:
            nonlocal next_tag
            while next_tag in reserved_tags or (_PROTO_RESERVED_TAG_START <= next_tag <= _PROTO_RESERVED_TAG_END):
                next_tag = (
                    _PROTO_RESERVED_TAG_END + 1
                    if _PROTO_RESERVED_TAG_START <= next_tag <= _PROTO_RESERVED_TAG_END
                    else next_tag + 1
                )
            tag = next_tag
            reserved_tags.add(tag)
            next_tag += 1
            return tag

        proto_fields: list[ProtoFieldSpec] = []
        for fld in ordered_fields:
            raw_hint = hints.get(fld.name, fld.type)
            type_info = fld.type
            explicit_tag = explicit_tags.get(fld.name)

            if isinstance(type_info, msgspec.inspect.AnyType):
                msg = f"Unrepresentable type Any for field {msg_name}.{fld.name}"
                raise ValueError(msg)

            if isinstance(
                type_info,
                msgspec.inspect.ListType | msgspec.inspect.SetType | msgspec.inspect.FrozenSetType,
            ):
                item_proto = self._scalar_or_message_type(
                    type_info.item_type,
                    type_names=type_names,
                    is_empty_struct=is_empty_struct,
                    context=f"{msg_name}.{fld.name}",
                )
                proto_fields.append(
                    ProtoFieldSpec(
                        name=fld.name,
                        proto_type=item_proto,
                        number=explicit_tag if explicit_tag is not None else _alloc_tag(),
                        repeated=True,
                    )
                )
                continue

            if isinstance(type_info, msgspec.inspect.DictType):
                key_proto = self._scalar_or_message_type(
                    type_info.key_type,
                    type_names=type_names,
                    is_empty_struct=is_empty_struct,
                    context=f"{msg_name}.{fld.name}",
                )
                if key_proto not in _VALID_PROTO_MAP_KEYS:
                    msg = f"Illegal proto3 map key type {key_proto!r} for field {msg_name}.{fld.name}"
                    raise ValueError(msg)
                val_proto = self._scalar_or_message_type(
                    type_info.value_type,
                    type_names=type_names,
                    is_empty_struct=is_empty_struct,
                    context=f"{msg_name}.{fld.name}",
                )
                proto_fields.append(
                    ProtoFieldSpec(
                        name=fld.name,
                        proto_type=key_proto,
                        number=explicit_tag if explicit_tag is not None else _alloc_tag(),
                        map_key_type=key_proto,
                        map_value_type=val_proto,
                    )
                )
                continue

            if isinstance(type_info, msgspec.inspect.UnionType):
                non_none = [t for t in type_info.types if not isinstance(t, msgspec.inspect.NoneType)]
                has_none = any(isinstance(t, msgspec.inspect.NoneType) for t in type_info.types)
                if len(non_none) == 1 and has_none:
                    inner_proto = self._scalar_or_message_type(
                        non_none[0],
                        type_names=type_names,
                        is_empty_struct=is_empty_struct,
                        context=f"{msg_name}.{fld.name}",
                    )
                    proto_fields.append(
                        ProtoFieldSpec(
                            name=fld.name,
                            proto_type=inner_proto,
                            number=explicit_tag if explicit_tag is not None else _alloc_tag(),
                            optional=True,
                        )
                    )
                    continue
                if len(non_none) >= 2:
                    if explicit_tag is not None:
                        msg = f"Cannot assign a single proto_tag to multi-branch union field {msg_name}.{fld.name}"
                        raise ValueError(msg)
                    used_variant_names: set[str] = set()
                    for idx, member in enumerate(non_none, start=1):
                        if isinstance(
                            member,
                            msgspec.inspect.ListType
                            | msgspec.inspect.SetType
                            | msgspec.inspect.FrozenSetType
                            | msgspec.inspect.DictType,
                        ):
                            msg = f"Repeated or map variant is not allowed in proto3 oneof {msg_name}.{fld.name}"
                            raise ValueError(msg)
                        member_proto = self._scalar_or_message_type(
                            member,
                            type_names=type_names,
                            is_empty_struct=is_empty_struct,
                            context=f"{msg_name}.{fld.name}",
                        )
                        suffix = snake_case(member_proto.rsplit(".", 1)[-1]) or f"v{idx}"
                        v_name = f"{fld.name}_{suffix}"
                        while v_name in used_variant_names:
                            v_name = f"{v_name}_{idx}"
                        used_variant_names.add(v_name)
                        proto_fields.append(
                            ProtoFieldSpec(
                                name=v_name,
                                proto_type=member_proto,
                                number=_alloc_tag(),
                                optional=True,
                                oneof=fld.name,
                            )
                        )
                    continue
                msg = f"Unsupported union type for field {msg_name}.{fld.name}"
                raise ValueError(msg)

            proto_type = self._scalar_or_message_type(
                type_info,
                type_names=type_names,
                is_empty_struct=is_empty_struct,
                context=f"{msg_name}.{fld.name}",
                raw_hint=raw_hint,
            )
            proto_fields.append(
                ProtoFieldSpec(
                    name=fld.name,
                    proto_type=proto_type,
                    number=explicit_tag if explicit_tag is not None else _alloc_tag(),
                )
            )

        return ProtoMessageSpec(name=msg_name, fields=tuple(proto_fields))

    def _scalar_or_message_type(
        self,
        type_info: msgspec.inspect.Type,
        *,
        type_names: Mapping[type[Any], str],
        is_empty_struct: Any,
        context: str,
        raw_hint: Any = None,
    ) -> str:
        """Map a msgspec.inspect.Type node to its proto3 scalar, well-known, enum, or message type name."""
        if isinstance(type_info, msgspec.inspect.AnyType):
            msg = f"Unrepresentable type Any for {context}"
            raise ValueError(msg)
        if isinstance(type_info, msgspec.inspect.IntType):
            return "int64"
        if isinstance(type_info, msgspec.inspect.FloatType):
            return "double"
        if isinstance(type_info, msgspec.inspect.StrType | msgspec.inspect.UUIDType | msgspec.inspect.DecimalType):
            return "string"
        if isinstance(type_info, msgspec.inspect.BoolType):
            return "bool"
        if isinstance(type_info, msgspec.inspect.BytesType | msgspec.inspect.ByteArrayType):
            return "bytes"
        if isinstance(type_info, msgspec.inspect.DateTimeType):
            return "google.protobuf.Timestamp"
        if isinstance(type_info, msgspec.inspect.EnumType):
            if not issubclass(type_info.cls, enum.IntEnum):
                msg = f"Proto3 enum {type_info.cls.__name__!r} in {context} must inherit from enum.IntEnum"
                raise ValueError(msg)
            return type_names[type_info.cls]
        if isinstance(type_info, msgspec.inspect.StructType):
            if is_empty_struct(type_info.cls):
                return "google.protobuf.Empty"
            return type_names[type_info.cls]
        unwrapped = _unwrap_annotated(raw_hint)
        if unwrapped is decimal.Decimal or unwrapped is uuid.UUID:
            return "string"
        if unwrapped is datetime.datetime:
            return "google.protobuf.Timestamp"
        msg = f"Unrepresentable type {type_info!r} for {context}"
        raise ValueError(msg)


def _unwrap_annotated(hint: Any) -> Any:
    cursor = hint
    while typing.get_origin(cursor) is typing.Annotated:
        args = typing.get_args(cursor)
        cursor = args[0] if args else Any
    return cursor


def _get_struct_hints(struct_cls: type[Any]) -> dict[str, Any]:
    try:
        return typing.get_type_hints(struct_cls, include_extras=True)
    except (NameError, TypeError, AttributeError, ValueError, SyntaxError):
        return dict(getattr(struct_cls, "__annotations__", {}) or {})


def _extract_proto_tag(raw_hint: Any, context: str) -> int | None:
    """Extract and validate ``Annotated[..., {'proto_tag': int}]`` metadata."""
    cursor = raw_hint
    found: int | None = None
    while typing.get_origin(cursor) is typing.Annotated:
        args = typing.get_args(cursor)
        for meta in args[1:]:
            if isinstance(meta, Mapping) and "proto_tag" in meta:
                raw_tag = meta["proto_tag"]
                if isinstance(raw_tag, bool) or not isinstance(raw_tag, int):
                    msg = f"Invalid proto_tag {raw_tag!r} on {context}: expected positive integer"
                    raise ValueError(msg)
                if raw_tag < 1 or raw_tag > _PROTO_MAX_TAG:
                    msg = f"Invalid proto_tag {raw_tag} on {context}: must be between 1 and {_PROTO_MAX_TAG}"
                    raise ValueError(msg)
                if _PROTO_RESERVED_TAG_START <= raw_tag <= _PROTO_RESERVED_TAG_END:
                    msg = f"Illegal reserved proto_tag {raw_tag} on {context} (19000..19999 is reserved)"
                    raise ValueError(msg)
                if found is not None and found != raw_tag:
                    msg = f"Conflicting proto_tag values {found} and {raw_tag} on {context}"
                    raise ValueError(msg)
                found = raw_tag
        cursor = args[0] if args else None
    return found


def _qualified_proto_name(cls: type[Any], used_names: set[str]) -> str:
    """Build a collision-free qualified proto3 identifier from ``cls.__module__`` and ``cls.__qualname__``."""
    parts = [p for p in f"{cls.__module__}.{cls.__qualname__}".split(".") if p and p != "<locals>"]
    cleaned_parts = [_IDENT_CLEAN_RE.sub("_", p).strip("_") for p in parts]
    cleaned_parts = [p for p in cleaned_parts if p]
    base = "_".join(cleaned_parts) or cls.__name__
    if not base[0].isalpha() and base[0] != "_":
        base = f"T_{base}"
    candidate = base
    suffix = 2
    while candidate in used_names:
        candidate = f"{base}_{suffix}"
        suffix += 1
    return candidate
