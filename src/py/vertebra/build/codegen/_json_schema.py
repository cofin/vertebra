"""JSON Schema to TypeNode conversion and parameter marker resolution."""

from typing import Any
from urllib.parse import unquote

import msgspec

from vertebra.build.codegen._ir import (
    AnnotatedType,
    ArrayType,
    GenericType,
    LiteralType,
    NamedTypeRef,
    ObjectType,
    PrimitiveType,
    RawType,
    TupleType,
    TypeNode,
    UnionType,
    UnknownType,
)
from vertebra.di import Dependency
from vertebra.framework.params import BodyKwarg, ParameterKwarg, ParameterLocation
from vertebra.framework.params.markers import Location, SkipValidationMarker
from vertebra.typing import UNSET, Empty

__all__ = (
    "ParameterResolution",
    "json_schema_to_type_node",
    "resolve_parameter_node",
)

_STRING_FORMATS: frozenset[str] = frozenset({"uuid", "date-time", "date", "time", "duration", "decimal"})
"""JSON Schema string formats the codegen IR carries on ``PrimitiveType.format``."""

_UNSUPPORTED_SCHEMA_KEYWORDS: tuple[str, ...] = (
    "if",
    "then",
    "else",
    "not",
    "dependentSchemas",
    "dependentRequired",
)

_CONSTRAINT_ATTRS: tuple[str, ...] = (
    "ge",
    "gt",
    "le",
    "lt",
    "multiple_of",
    "min_length",
    "max_length",
    "min_items",
    "max_items",
    "unique_items",
    "pattern",
)


class ParameterResolution(msgspec.Struct, frozen=True):
    """Normalized parameter metadata extracted from Litestar v2 and v3 Annotated markers."""

    name: str
    external_name: str
    base_type: TypeNode
    location: ParameterLocation
    media_type: str | None
    constraints: tuple[tuple[str, object], ...]
    include_in_schema: bool
    skip_validation: bool
    required: bool = True


def _decode_json_pointer_token(token: str) -> str:
    """Decode an RFC 6901 JSON Pointer reference token."""
    return token.replace("~1", "/").replace("~0", "~")


def _resolve_local_ref(ref: str, root: dict[str, Any]) -> tuple[dict[str, Any] | bool, str]:
    """Resolve a local URI-fragment JSON Pointer *ref* against *root* per RFC 6901."""
    if not ref.startswith("#"):
        msg = f"External JSON Schema $ref is not supported: {ref!r}"
        raise ValueError(msg)
    if ref == "#":
        title = root.get("title")
        return root, title if isinstance(title, str) and title else "Root"
    if not ref.startswith("#/"):
        msg = f"Malformed local JSON Schema $ref: {ref!r}"
        raise ValueError(msg)
    raw_tokens = ref[2:].split("/")
    tokens = [_decode_json_pointer_token(unquote(tok)) for tok in raw_tokens]
    cursor: Any = root
    for token in tokens:
        if isinstance(cursor, dict) and token in cursor:
            cursor = cursor[token]
        elif isinstance(cursor, list) and token.isdigit() and int(token) < len(cursor):
            cursor = cursor[int(token)]
        else:
            msg = f"Unresolvable JSON Schema $ref: {ref!r}"
            raise ValueError(msg)
    if not isinstance(cursor, (dict, bool)):
        msg = f"JSON Schema $ref {ref!r} does not resolve to a schema object or boolean schema"
        raise ValueError(msg)
    return cursor, tokens[-1]


def _extract_schema_constraints(schema: dict[str, Any]) -> list[tuple[str, object]]:
    """Extract supported JSON Schema validation constraints as IR metadata tuples."""
    constraints: list[tuple[str, object]] = []
    if "minimum" in schema:
        key = "gt" if schema.get("exclusiveMinimum") is True else "ge"
        constraints.append((key, schema["minimum"]))
    elif isinstance(schema.get("exclusiveMinimum"), (int, float)) and not isinstance(
        schema.get("exclusiveMinimum"), bool
    ):
        constraints.append(("gt", schema["exclusiveMinimum"]))

    if "maximum" in schema:
        key = "lt" if schema.get("exclusiveMaximum") is True else "le"
        constraints.append((key, schema["maximum"]))
    elif isinstance(schema.get("exclusiveMaximum"), (int, float)) and not isinstance(
        schema.get("exclusiveMaximum"), bool
    ):
        constraints.append(("lt", schema["exclusiveMaximum"]))

    if "multipleOf" in schema:
        constraints.append(("multiple_of", schema["multipleOf"]))
    if "minLength" in schema:
        constraints.append(("min_length", schema["minLength"]))
    if "maxLength" in schema:
        constraints.append(("max_length", schema["maxLength"]))
    if "pattern" in schema:
        constraints.append(("pattern", schema["pattern"]))
    if "minItems" in schema:
        constraints.append(("min_items", schema["minItems"]))
    if "maxItems" in schema:
        constraints.append(("max_items", schema["maxItems"]))
    if schema.get("uniqueItems") is True:
        constraints.append(("unique_items", True))
    return constraints


def _merge_object_types(branches: list[ObjectType], *, name: str | None) -> ObjectType:
    """Merge compatible ``ObjectType`` branches from an ``allOf`` intersection."""
    merged_fields: dict[str, TypeNode] = {}
    required_fields: set[str] = set()
    merged_defaults: dict[str, object] = {}
    closed = any(branch.closed for branch in branches)

    for branch in branches:
        for field_name, field_node in branch.fields.items():
            if field_name in merged_fields:
                existing = merged_fields[field_name]
                if existing != field_node:
                    if isinstance(existing, ObjectType) and isinstance(field_node, ObjectType):
                        merged_fields[field_name] = _merge_object_types([existing, field_node], name=existing.name)
                    else:
                        msg = f"Incompatible allOf property type for {field_name!r}"
                        raise ValueError(msg)
            else:
                merged_fields[field_name] = field_node
            if field_name not in branch.optional_fields:
                required_fields.add(field_name)
        for field_name, default_val in branch.defaults.items():
            if field_name in merged_defaults and (
                merged_defaults[field_name] != default_val or type(merged_defaults[field_name]) is not type(default_val)
            ):
                msg = f"Conflicting allOf default for {field_name!r}"
                raise ValueError(msg)
            merged_defaults[field_name] = default_val

    for branch in branches:
        if branch.closed:
            extra_keys = set(merged_fields) - set(branch.fields)
            if extra_keys:
                msg = f"Incompatible allOf intersection adds fields {sorted(extra_keys)!r} to closed object"
                raise ValueError(msg)

    optional_fields = set(merged_fields) - required_fields
    return ObjectType(
        fields=merged_fields,
        name=name,
        optional_fields=optional_fields,
        defaults=merged_defaults,
        closed=closed,
    )


def json_schema_to_type_node(
    schema: dict[str, Any] | bool,
    *,
    name: str | None = None,
    root: dict[str, Any] | None = None,
    _active_refs: frozenset[str] = frozenset(),
) -> TypeNode:
    """Convert a JSON Schema dict or boolean schema into a TypeNode IR node with optional constraints."""
    if isinstance(schema, bool):
        return UnknownType() if schema else RawType("never")

    doc_root = root if root is not None else schema

    for unsupported in _UNSUPPORTED_SCHEMA_KEYWORDS:
        if unsupported in schema:
            msg = f"Unsupported JSON Schema conditional keyword {unsupported!r}"
            raise ValueError(msg)

    constraints = _extract_schema_constraints(schema)

    ref = schema.get("$ref")
    if isinstance(ref, str):
        target_schema, ref_name = _resolve_local_ref(ref, doc_root)
        if ref in _active_refs:
            ref_node: TypeNode = NamedTypeRef(ref_name)
        else:
            ref_node = json_schema_to_type_node(
                target_schema,
                name=ref_name,
                root=doc_root,
                _active_refs=_active_refs | {ref},
            )
        if constraints:
            if isinstance(ref_node, AnnotatedType):
                return AnnotatedType(base=ref_node.base, metadata=(*ref_node.metadata, *constraints))
            return AnnotatedType(base=ref_node, metadata=tuple(constraints))
        return ref_node

    all_of = schema.get("allOf")
    if isinstance(all_of, list):
        if not all_of:
            msg = "JSON Schema allOf must be a non-empty list"
            raise ValueError(msg)
        resolved_branches: list[TypeNode] = []
        for branch in all_of:
            if not isinstance(branch, (dict, bool)):
                msg = "JSON Schema allOf entries must be schema objects or booleans"
                raise ValueError(msg)
            resolved_branches.append(json_schema_to_type_node(branch, root=doc_root, _active_refs=_active_refs))
        if "properties" in schema or "required" in schema or "additionalProperties" in schema:
            outer_copy = {k: v for k, v in schema.items() if k != "allOf"}
            outer_copy.setdefault("type", "object")
            resolved_branches.append(
                json_schema_to_type_node(outer_copy, name=name, root=doc_root, _active_refs=_active_refs)
            )
        if all(isinstance(branch, ObjectType) for branch in resolved_branches):
            obj_branches = [branch for branch in resolved_branches if isinstance(branch, ObjectType)]
            merged: TypeNode = _merge_object_types(obj_branches, name=name or schema.get("title"))
            if constraints:
                return AnnotatedType(base=merged, metadata=tuple(constraints))
            return merged
        first = resolved_branches[0]
        if all(branch == first for branch in resolved_branches[1:]):
            if constraints:
                return AnnotatedType(base=first, metadata=tuple(constraints))
            return first
        msg = "Incompatible JSON Schema allOf intersection across non-object or conflicting types"
        raise ValueError(msg)

    if "const" in schema:
        return LiteralType(schema["const"])

    enum_values = schema.get("enum")
    if isinstance(enum_values, list) and enum_values:
        if len(enum_values) == 1:
            return LiteralType(enum_values[0])
        return UnionType(tuple(LiteralType(item) for item in enum_values))

    for union_key in ("oneOf", "anyOf"):
        variants = schema.get(union_key)
        if isinstance(variants, list) and variants:
            return UnionType(
                tuple(
                    json_schema_to_type_node(v, root=doc_root, _active_refs=_active_refs)
                    for v in variants
                    if isinstance(v, (dict, bool))
                )
            )

    schema_type = schema.get("type")
    if isinstance(schema_type, list):
        return UnionType(
            tuple(
                json_schema_to_type_node({**schema, "type": t}, root=doc_root, _active_refs=_active_refs)
                for t in schema_type
            )
        )

    base_node: TypeNode
    if schema_type == "string":
        string_format = schema.get("format")
        if string_format == "binary":
            base_node = PrimitiveType("Uint8Array")
        elif string_format in _STRING_FORMATS:
            base_node = PrimitiveType("string", format=string_format)
        else:
            base_node = PrimitiveType("string")
    elif schema_type == "integer":
        base_node = PrimitiveType("number", format="integer")
    elif schema_type == "number":
        base_node = PrimitiveType("number")
    elif schema_type == "boolean":
        base_node = PrimitiveType("boolean")
    elif schema_type == "null":
        base_node = PrimitiveType("null")
    elif schema_type == "array":
        prefix_items = schema.get("prefixItems")
        if isinstance(prefix_items, list):
            base_node = TupleType(
                tuple(
                    json_schema_to_type_node(i, root=doc_root, _active_refs=_active_refs)
                    for i in prefix_items
                    if isinstance(i, (dict, bool))
                )
            )
        else:
            items = schema.get("items")
            if isinstance(items, list):
                base_node = TupleType(
                    tuple(
                        json_schema_to_type_node(i, root=doc_root, _active_refs=_active_refs)
                        for i in items
                        if isinstance(i, (dict, bool))
                    )
                )
            elif isinstance(items, (dict, bool)):
                base_node = ArrayType(json_schema_to_type_node(items, root=doc_root, _active_refs=_active_refs))
            else:
                base_node = ArrayType(UnknownType())
    elif schema_type == "object" or "properties" in schema:
        props = schema.get("properties")
        additional_props = schema.get("additionalProperties")
        closed = additional_props is False
        if isinstance(props, dict):
            req_set = set(schema.get("required", ()))
            fields: dict[str, TypeNode] = {}
            opt_fields: set[str] = set()
            defaults: dict[str, object] = {}
            for prop_name, prop_schema in props.items():
                if isinstance(prop_schema, (dict, bool)):
                    fields[prop_name] = json_schema_to_type_node(
                        prop_schema,
                        root=doc_root,
                        _active_refs=_active_refs,
                    )
                    if prop_name not in req_set:
                        opt_fields.add(prop_name)
                    if isinstance(prop_schema, dict) and "default" in prop_schema:
                        defaults[prop_name] = prop_schema["default"]
            base_node = ObjectType(
                fields=fields,
                name=name or schema.get("title"),
                optional_fields=opt_fields,
                defaults=defaults,
                closed=closed,
            )
        elif isinstance(additional_props, dict):
            val_node = json_schema_to_type_node(
                additional_props,
                root=doc_root,
                _active_refs=_active_refs,
            )
            base_node = GenericType("Record", (PrimitiveType("string"), val_node))
        else:
            base_node = ObjectType(
                fields={},
                name=name or schema.get("title"),
                closed=closed,
            )
    else:
        base_node = UnknownType()

    if constraints:
        return AnnotatedType(base=base_node, metadata=tuple(constraints))
    return base_node


def resolve_parameter_node(
    param_name: str,
    node: TypeNode,
    *,
    path_param_names: set[str] | None = None,
) -> ParameterResolution:
    """Inspect a TypeNode and unwrap Litestar v2 and v3 Annotated markers into a ParameterResolution."""
    metadata_items: list[object] = []
    cursor = node
    while isinstance(cursor, AnnotatedType):
        metadata_items.extend(cursor.metadata)
        cursor = cursor.base

    location: ParameterLocation = "path" if (path_param_names and param_name in path_param_names) else "query"
    external_name = param_name
    media_type: str | None = None
    include_in_schema = True
    skip_validation = False
    required = True
    constraints: list[tuple[str, object]] = []

    for meta in metadata_items:
        if isinstance(meta, Dependency) or type(meta).__name__ in {
            "Dependency",
            "DependencyKwarg",
            "Depends",
        }:
            include_in_schema = False
            continue

        if isinstance(meta, SkipValidationMarker) or getattr(meta, "skip_validation", False) is True:
            skip_validation = True
            continue

        if isinstance(meta, Location):
            location = meta.location
            if meta.media_type is not None:
                media_type = meta.media_type
            continue

        if isinstance(meta, BodyKwarg) or type(meta).__name__ in {"BodyKwarg", "Body"}:
            location = "body"
            raw_media = getattr(meta, "media_type", "application/json")
            media_type = str(raw_media) if raw_media else "application/json"
            if getattr(meta, "include_in_schema", True) is False:
                include_in_schema = False
            continue

        meta_cls_name = type(meta).__name__
        if isinstance(meta, ParameterKwarg) or meta_cls_name in {
            "ParameterKwarg",
            "PathParameter",
            "QueryParameter",
            "HeaderParameter",
            "CookieParameter",
            "Param",
            "Path",
            "Query",
            "Header",
            "Cookie",
        }:
            if getattr(meta, "include_in_schema", True) is False:
                include_in_schema = False
            param_type_val = getattr(meta, "param_type", None)
            if param_type_val in {"path", "query", "header", "cookie"}:
                location = param_type_val
            elif meta_cls_name in {"PathParameter", "Path"}:
                location = "path"
            elif meta_cls_name in {"QueryParameter", "Query"}:
                location = "query"
            elif meta_cls_name in {"HeaderParameter", "Header"}:
                location = "header"
            elif meta_cls_name in {"CookieParameter", "Cookie"}:
                location = "cookie"
            alias_name = getattr(meta, "name", None) or getattr(meta, "alias", None)
            if isinstance(alias_name, str) and alias_name:
                external_name = alias_name
            header_val = getattr(meta, "header", None)
            cookie_val = getattr(meta, "cookie", None)
            query_val = getattr(meta, "query", None)
            if header_val:
                location = "header"
                external_name = str(header_val)
            elif cookie_val:
                location = "cookie"
                external_name = str(cookie_val)
            elif query_val:
                location = "query"
                external_name = str(query_val)
            if getattr(meta, "required", True) is False:
                required = False
            for key in _CONSTRAINT_ATTRS:
                val = getattr(meta, key, None)
                if val is not None and val is not UNSET and val is not Empty:
                    constraints.append((key, val))
            default_val = getattr(meta, "default", UNSET)
            if (
                default_val is not UNSET
                and default_val is not Empty
                and default_val is not Ellipsis
                and (default_val is not None or getattr(meta, "required", True) is False)
            ):
                constraints.append(("default", default_val))
                required = False
            continue

        if isinstance(meta, tuple) and len(meta) == 2 and isinstance(meta[0], str):
            constraints.append((meta[0], meta[1]))
            continue

        for key in _CONSTRAINT_ATTRS:
            val = getattr(meta, key, None)
            if val is not None:
                constraints.append((key, val))

    if (
        isinstance(cursor, ObjectType)
        and cursor.name
        and location == "query"
        and not (path_param_names and param_name in path_param_names)
        and not any(
            isinstance(m, (Location, ParameterKwarg))
            or type(m).__name__
            in {
                "ParameterKwarg",
                "PathParameter",
                "QueryParameter",
                "HeaderParameter",
                "CookieParameter",
                "Param",
                "Path",
                "Query",
                "Header",
                "Cookie",
            }
            for m in metadata_items
        )
    ):
        location = "body"
        media_type = media_type or "application/json"

    if location == "path":
        required = True

    return ParameterResolution(
        name=param_name,
        external_name=external_name,
        base_type=cursor,
        location=location,
        media_type=media_type,
        constraints=tuple(constraints),
        include_in_schema=include_in_schema,
        skip_validation=skip_validation,
        required=required,
    )
