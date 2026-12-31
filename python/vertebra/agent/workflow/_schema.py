"""JSON Schema subset compilation and cycle-safe validation for workflow payloads."""

import datetime
import math
import re
import uuid
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit

from vertebra.utils.serializers import schema as json_schema

__all__ = (
    "compile_response_schema",
    "validate_json_schema",
)

_MAX_SCHEMA_VALIDATION_DEPTH: int = 64
_SUPPORTED_SCHEMA_KEYS: frozenset[str] = frozenset(
    {
        "$defs",
        "$ref",
        "$schema",
        "additionalProperties",
        "anyOf",
        "const",
        "default",
        "definitions",
        "description",
        "enum",
        "exclusiveMaximum",
        "exclusiveMinimum",
        "format",
        "items",
        "maxItems",
        "maxLength",
        "maximum",
        "minItems",
        "minLength",
        "minimum",
        "oneOf",
        "pattern",
        "properties",
        "required",
        "title",
        "type",
        "uniqueItems",
    }
)
_SUPPORTED_JSON_TYPES: frozenset[str] = frozenset({"array", "boolean", "integer", "null", "number", "object", "string"})
_EMAIL_FORMAT_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def validate_json_schema(value: Any, schema: Mapping[str, Any]) -> None:
    """Validate a JSON-compatible value against a compiled JSON schema subset."""
    defs = _extract_schema_defs(schema)
    _validate_value_node(value, schema, defs, path="$", depth=0, active_refs=frozenset())


def compile_response_schema(response_schema: dict[str, Any] | type[Any] | None) -> dict[str, Any] | None:
    if response_schema is None:
        return None
    compiled: dict[str, Any] = (
        dict(response_schema) if isinstance(response_schema, Mapping) else json_schema(response_schema)
    )
    defs: dict[str, Any] = {}
    for defs_key in ("$defs", "definitions"):
        if defs_key in compiled:
            raw_defs = compiled[defs_key]
            if not isinstance(raw_defs, Mapping):
                msg = f"Interrupt response_schema {defs_key} must be a mapping"
                raise ValueError(msg)
            defs.update({str(k): v for k, v in raw_defs.items()})
    for def_name, def_schema in defs.items():
        _validate_schema_node(def_schema, defs, seen_refs={f"#/$defs/{def_name}", f"#/definitions/{def_name}"})
    _validate_schema_node(compiled, defs, seen_refs=set())
    return compiled


def _extract_schema_defs(schema: Mapping[str, Any]) -> dict[str, Any]:
    defs: dict[str, Any] = {}
    for defs_key in ("$defs", "definitions"):
        raw_defs = schema.get(defs_key)
        if isinstance(raw_defs, Mapping):
            defs.update({str(k): v for k, v in raw_defs.items()})
    return defs


def _validate_schema_node(
    schema: Any,
    defs: Mapping[str, Any],
    *,
    seen_refs: set[str],
    depth: int = 0,
) -> None:
    if depth > _MAX_SCHEMA_VALIDATION_DEPTH:
        msg = f"Interrupt response_schema exceeded maximum nesting depth ({_MAX_SCHEMA_VALIDATION_DEPTH})"
        raise ValueError(msg)
    if not isinstance(schema, Mapping):
        msg = f"Interrupt response_schema nodes must be mappings, got {type(schema).__name__}"
        raise ValueError(msg)
    for key in schema:
        if key not in _SUPPORTED_SCHEMA_KEYS:
            msg = f"Unsupported interrupt response_schema constraint: {key!r}"
            raise ValueError(msg)
    _validate_schema_ref(schema, defs, seen_refs=seen_refs, depth=depth)
    _validate_schema_type(schema)
    _validate_schema_scalars(schema)
    _validate_schema_children(schema, defs, seen_refs=seen_refs, depth=depth)


def _validate_schema_ref(
    schema: Mapping[str, Any],
    defs: Mapping[str, Any],
    *,
    seen_refs: set[str],
    depth: int,
) -> None:
    if "$ref" not in schema:
        return
    ref = schema["$ref"]
    if not isinstance(ref, str):
        msg = "Interrupt response_schema $ref must be a string"
        raise ValueError(msg)
    if ref.startswith("#/$defs/"):
        ref_name = ref[len("#/$defs/") :]
    elif ref.startswith("#/definitions/"):
        ref_name = ref[len("#/definitions/") :]
    else:
        msg = f"Unsupported or external interrupt response_schema $ref: {ref!r}"
        raise ValueError(msg)
    if ref_name not in defs:
        msg = f"Unresolved interrupt response_schema $ref: {ref!r}"
        raise ValueError(msg)
    if ref not in seen_refs:
        _validate_schema_node(defs[ref_name], defs, seen_refs=seen_refs | {ref}, depth=depth + 1)


def _validate_schema_type(schema: Mapping[str, Any]) -> None:
    raw_type = schema.get("type")
    if raw_type is None:
        return
    if isinstance(raw_type, str):
        if raw_type not in _SUPPORTED_JSON_TYPES:
            msg = f"Unsupported interrupt response_schema type: {raw_type!r}"
            raise ValueError(msg)
        return
    if isinstance(raw_type, list) and all(isinstance(t, str) and t in _SUPPORTED_JSON_TYPES for t in raw_type):
        return
    msg = f"Invalid interrupt response_schema type: {raw_type!r}"
    raise ValueError(msg)


def _validate_schema_scalars(schema: Mapping[str, Any]) -> None:
    if "$schema" in schema and not isinstance(schema["$schema"], str):
        raise ValueError("Interrupt response_schema $schema must be a string")
    if "format" in schema and not isinstance(schema["format"], str):
        raise ValueError("Interrupt response_schema format must be a string")
    for num_key in ("minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"):
        if num_key in schema:
            bound = schema[num_key]
            if isinstance(bound, bool) or not isinstance(bound, (int, float)) or not math.isfinite(bound):
                msg = f"Interrupt response_schema {num_key} must be a finite number"
                raise ValueError(msg)
    for int_key in ("minLength", "maxLength", "minItems", "maxItems"):
        if int_key in schema:
            bound = schema[int_key]
            if isinstance(bound, bool) or not isinstance(bound, int) or bound < 0:
                msg = f"Interrupt response_schema {int_key} must be a non-negative integer"
                raise ValueError(msg)
    if "pattern" in schema:
        pattern = schema["pattern"]
        if not isinstance(pattern, str):
            raise ValueError("Interrupt response_schema pattern must be a string")
        try:
            re.compile(pattern)
        except re.error as exc:
            msg = f"Interrupt response_schema pattern is not a valid regular expression: {pattern!r}"
            raise ValueError(msg) from exc
    if "uniqueItems" in schema and not isinstance(schema["uniqueItems"], bool):
        raise ValueError("Interrupt response_schema uniqueItems must be a boolean")
    if "required" in schema:
        required = schema["required"]
        if not isinstance(required, (list, tuple)) or not all(isinstance(item, str) for item in required):
            raise ValueError("Interrupt response_schema required must be a sequence of strings")
    if "enum" in schema:
        enum_values = schema["enum"]
        if not isinstance(enum_values, (list, tuple)) or not enum_values:
            raise ValueError("Interrupt response_schema enum must be a non-empty sequence")


def _validate_schema_children(
    schema: Mapping[str, Any],
    defs: Mapping[str, Any],
    *,
    seen_refs: set[str],
    depth: int,
) -> None:
    if "properties" in schema:
        props = schema["properties"]
        if not isinstance(props, Mapping):
            raise ValueError("Interrupt response_schema properties must be a mapping")
        for prop_key, prop_schema in props.items():
            if not isinstance(prop_key, str):
                raise ValueError("Interrupt response_schema property names must be strings")
            _validate_schema_node(prop_schema, defs, seen_refs=seen_refs, depth=depth + 1)
    if "additionalProperties" in schema:
        addl = schema["additionalProperties"]
        if not isinstance(addl, bool):
            _validate_schema_node(addl, defs, seen_refs=seen_refs, depth=depth + 1)
    if "items" in schema:
        items = schema["items"]
        if isinstance(items, list):
            for item_schema in items:
                _validate_schema_node(item_schema, defs, seen_refs=seen_refs, depth=depth + 1)
        else:
            _validate_schema_node(items, defs, seen_refs=seen_refs, depth=depth + 1)
    for branch_key in ("anyOf", "oneOf"):
        if branch_key in schema:
            branches = schema[branch_key]
            if not isinstance(branches, list):
                msg = f"Interrupt response_schema {branch_key} must be a list"
                raise ValueError(msg)
            for branch in branches:
                _validate_schema_node(branch, defs, seen_refs=seen_refs, depth=depth + 1)


def _json_equal(left: Any, right: Any) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return isinstance(left, bool) and isinstance(right, bool) and left is right
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return math.isfinite(left) and math.isfinite(right) and left == right
    if isinstance(left, Mapping) and isinstance(right, Mapping):
        return left.keys() == right.keys() and all(_json_equal(left[k], right[k]) for k in left)
    if isinstance(left, (list, tuple)) and isinstance(right, (list, tuple)):
        return len(left) == len(right) and all(_json_equal(x, y) for x, y in zip(left, right, strict=True))
    return type(left) is type(right) and left == right


def _matches_json_type(value: Any, json_type: str) -> bool:
    if json_type == "null":
        return value is None
    if json_type == "boolean":
        return isinstance(value, bool)
    if json_type == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if json_type == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    if json_type == "string":
        return isinstance(value, str)
    if json_type == "array":
        return isinstance(value, (list, tuple))
    if json_type == "object":
        return isinstance(value, Mapping)
    return False


def _validate_value_node(
    value: Any,
    schema: Mapping[str, Any],
    defs: Mapping[str, Any],
    *,
    path: str,
    depth: int,
    active_refs: frozenset[tuple[str, int]],
) -> None:
    if depth > _MAX_SCHEMA_VALIDATION_DEPTH:
        msg = f"Maximum JSON schema validation depth ({_MAX_SCHEMA_VALIDATION_DEPTH}) exceeded at {path}"
        raise ValueError(msg)
    _validate_value_combinators(value, schema, defs, path=path, depth=depth, active_refs=active_refs)
    if "const" in schema and not _json_equal(value, schema["const"]):
        msg = f"Value at {path} does not match const {schema['const']!r}"
        raise ValueError(msg)
    if "enum" in schema:
        options = schema["enum"]
        if not any(_json_equal(value, option) for option in options):
            msg = f"Value {value!r} at {path} is not in enum {options!r}"
            raise ValueError(msg)
    if "type" in schema:
        raw_type = schema["type"]
        expected = (raw_type,) if isinstance(raw_type, str) else tuple(raw_type)
        if not any(_matches_json_type(value, item) for item in expected):
            msg = f"Value at {path} expected JSON type {raw_type!r}, got {type(value).__name__}"
            raise ValueError(msg)
    if isinstance(value, float) and not math.isfinite(value):
        msg = f"Value at {path} must be a finite JSON number"
        raise ValueError(msg)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        _validate_number_bounds(value, schema, path=path)
    if isinstance(value, str):
        _validate_string_bounds(value, schema, path=path)
    if isinstance(value, Mapping):
        _validate_mapping_node(value, schema, defs, path=path, depth=depth, active_refs=active_refs)
    if isinstance(value, (list, tuple)):
        _validate_sequence_node(value, schema, defs, path=path, depth=depth, active_refs=active_refs)


def _validate_value_combinators(
    value: Any,
    schema: Mapping[str, Any],
    defs: Mapping[str, Any],
    *,
    path: str,
    depth: int,
    active_refs: frozenset[tuple[str, int]],
) -> None:
    if "$ref" in schema:
        ref = schema["$ref"]
        if isinstance(ref, str) and ref.startswith("#/$defs/"):
            ref_name = ref[len("#/$defs/") :]
        elif isinstance(ref, str) and ref.startswith("#/definitions/"):
            ref_name = ref[len("#/definitions/") :]
        else:
            msg = f"Unsupported or external $ref at {path}: {ref!r}"
            raise ValueError(msg)
        if ref_name not in defs:
            msg = f"Unresolved $ref at {path}: {ref!r}"
            raise ValueError(msg)
        ref_key = (ref, id(value))
        if ref_key in active_refs:
            msg = f"Cyclic $ref detected at {path}: {ref!r}"
            raise ValueError(msg)
        _validate_value_node(
            value,
            defs[ref_name],
            defs,
            path=path,
            depth=depth + 1,
            active_refs=active_refs | {ref_key},
        )
    if "anyOf" in schema:
        matched_any = False
        for branch in schema["anyOf"]:
            try:
                _validate_value_node(value, branch, defs, path=path, depth=depth + 1, active_refs=active_refs)
            except ValueError:
                continue
            matched_any = True
            break
        if not matched_any:
            msg = f"Value at {path} does not match anyOf schema"
            raise ValueError(msg)
    if "oneOf" in schema:
        matches = 0
        for branch in schema["oneOf"]:
            try:
                _validate_value_node(value, branch, defs, path=path, depth=depth + 1, active_refs=active_refs)
            except ValueError:
                continue
            matches += 1
        if matches != 1:
            msg = f"Value at {path} must match exactly one oneOf schema (matched {matches})"
            raise ValueError(msg)


def _validate_number_bounds(value: int | float, schema: Mapping[str, Any], *, path: str) -> None:
    if "minimum" in schema and value < schema["minimum"]:
        msg = f"Value at {path} is less than minimum {schema['minimum']}"
        raise ValueError(msg)
    if "maximum" in schema and value > schema["maximum"]:
        msg = f"Value at {path} is greater than maximum {schema['maximum']}"
        raise ValueError(msg)
    if "exclusiveMinimum" in schema and value <= schema["exclusiveMinimum"]:
        msg = f"Value at {path} must be greater than exclusiveMinimum {schema['exclusiveMinimum']}"
        raise ValueError(msg)
    if "exclusiveMaximum" in schema and value >= schema["exclusiveMaximum"]:
        msg = f"Value at {path} must be less than exclusiveMaximum {schema['exclusiveMaximum']}"
        raise ValueError(msg)


def _validate_string_bounds(value: str, schema: Mapping[str, Any], *, path: str) -> None:
    if "minLength" in schema and len(value) < schema["minLength"]:
        msg = f"String at {path} is shorter than minLength {schema['minLength']}"
        raise ValueError(msg)
    if "maxLength" in schema and len(value) > schema["maxLength"]:
        msg = f"String at {path} exceeds maxLength {schema['maxLength']}"
        raise ValueError(msg)
    if "pattern" in schema and re.search(schema["pattern"], value) is None:
        msg = f"String at {path} does not match pattern"
        raise ValueError(msg)
    if "format" in schema and not _matches_string_format(value, schema["format"]):
        msg = f"String at {path} does not match format {schema['format']!r}"
        raise ValueError(msg)


def _validate_mapping_node(
    value: Mapping[Any, Any],
    schema: Mapping[str, Any],
    defs: Mapping[str, Any],
    *,
    path: str,
    depth: int,
    active_refs: frozenset[tuple[str, int]],
) -> None:
    for req_key in schema.get("required", ()):
        if req_key not in value:
            msg = f"Missing required property {req_key!r} at {path}"
            raise ValueError(msg)
    props = schema.get("properties", {})
    if isinstance(props, Mapping):
        for prop_name, prop_schema in props.items():
            if prop_name in value:
                _validate_value_node(
                    value[prop_name],
                    prop_schema,
                    defs,
                    path=f"{path}.{prop_name}",
                    depth=depth + 1,
                    active_refs=active_refs,
                )
    if "additionalProperties" in schema:
        addl = schema["additionalProperties"]
        known_keys = set(props.keys()) if isinstance(props, Mapping) else set()
        for key, item_val in value.items():
            if key not in known_keys:
                if addl is False:
                    msg = f"Additional property {key!r} is not allowed at {path}"
                    raise ValueError(msg)
                if isinstance(addl, Mapping):
                    _validate_value_node(
                        item_val,
                        addl,
                        defs,
                        path=f"{path}.{key}",
                        depth=depth + 1,
                        active_refs=active_refs,
                    )


def _validate_sequence_node(
    value: list[Any] | tuple[Any, ...],
    schema: Mapping[str, Any],
    defs: Mapping[str, Any],
    *,
    path: str,
    depth: int,
    active_refs: frozenset[tuple[str, int]],
) -> None:
    if "minItems" in schema and len(value) < schema["minItems"]:
        msg = f"Array at {path} has fewer than minItems {schema['minItems']}"
        raise ValueError(msg)
    if "maxItems" in schema and len(value) > schema["maxItems"]:
        msg = f"Array at {path} has more than maxItems {schema['maxItems']}"
        raise ValueError(msg)
    if schema.get("uniqueItems") is True:
        for idx, item_val in enumerate(value):
            for other_val in value[idx + 1 :]:
                if _json_equal(item_val, other_val):
                    msg = f"Array at {path} contains duplicate items"
                    raise ValueError(msg)
    if "items" in schema:
        items_schema = schema["items"]
        if isinstance(items_schema, list):
            for idx, item_val in enumerate(value):
                if idx < len(items_schema):
                    _validate_value_node(
                        item_val,
                        items_schema[idx],
                        defs,
                        path=f"{path}[{idx}]",
                        depth=depth + 1,
                        active_refs=active_refs,
                    )
        else:
            for idx, item_val in enumerate(value):
                _validate_value_node(
                    item_val,
                    items_schema,
                    defs,
                    path=f"{path}[{idx}]",
                    depth=depth + 1,
                    active_refs=active_refs,
                )


def _matches_string_format(value: str, fmt: str) -> bool:
    if fmt == "uuid":
        try:
            uuid.UUID(value)
        except ValueError:
            return False
        return True
    if fmt == "date":
        try:
            datetime.date.fromisoformat(value)
        except ValueError:
            return False
        return len(value) == 10
    if fmt == "date-time":
        if "T" not in value and "t" not in value:
            return False
        try:
            datetime.datetime.fromisoformat(value)
        except ValueError:
            return False
        return True
    if fmt == "time":
        try:
            datetime.time.fromisoformat(value)
        except ValueError:
            return False
        return True
    if fmt == "email":
        return _EMAIL_FORMAT_RE.match(value) is not None
    if fmt == "uri":
        if not value or any(ch.isspace() for ch in value):
            return False
        try:
            parsed = urlsplit(value)
            _ = parsed.port
        except ValueError:
            return False
        return bool(parsed.scheme and (parsed.netloc or parsed.path))
    return True
