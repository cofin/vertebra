"""Valibot v1 tree-shakeable TypeScript validation schema generator."""

import re
from collections.abc import Sequence

from vertebra.build.codegen._emitter import _BaseValidatorEmitter
from vertebra.build.codegen._ir import LiteralType, ObjectType, PrimitiveType, UnionType
from vertebra.build.codegen._json_schema import resolve_parameter_node
from vertebra.utils.serializers import encode_json

__all__ = ("ValibotGenerator",)

_VALIBOT_CONSTRAINTS: dict[str, str] = {
    "ge": "minValue",
    "gt": "gtValue",
    "le": "maxValue",
    "lt": "ltValue",
    "multiple_of": "multipleOf",
    "min_length": "minLength",
    "max_length": "maxLength",
    "min_items": "minLength",
    "max_items": "maxLength",
}

_VALIBOT_FORMATS: dict[tuple[str, str], str] = {
    ("number", "integer"): "v.pipe(v.number(), v.integer())",
    ("string", "uuid"): "v.pipe(v.string(), v.uuid())",
    ("string", "date"): "v.pipe(v.string(), v.isoDate())",
    (
        "string",
        "date-time",
    ): r"v.pipe(v.string(), v.regex(/^\d{4}-(?:0[1-9]|1[0-2])-(?:[12]\d|0[1-9]|3[01])[T ](?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,9})?(?:[Zz]|[+-](?:[01]\d|2[0-3]):?[0-5]\d)?$/))",
    (
        "string",
        "time",
    ): r"v.pipe(v.string(), v.regex(/^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,9})?(?:[Zz]|[+-](?:[01]\d|2[0-3]):?[0-5]\d)?$/))",
    (
        "string",
        "duration",
    ): r"v.pipe(v.string(), v.regex(/^[+-]?P(?:\d+W|(?=\d|T)(?:\d+Y)?(?:\d+M)?(?:\d+D)?(?:T(?=\d)(?:\d+H)?(?:\d+M)?(?:\d+(?:\.\d+)?S)?)?)$/))",
    (
        "string",
        "decimal",
    ): r"v.pipe(v.string(), v.regex(/^[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?$/))",
}
"""Valibot v1 validators for formatted scalars; aware and naive msgspec datetimes and times both validate."""


class ValibotGenerator(_BaseValidatorEmitter):
    """Generate Valibot v1 schemas from RouteMetadata, TypeNode IR, or JSON Schema dictionaries."""

    __slots__ = ()

    _import_line = "import * as v from 'valibot';"
    _prefix = "v"
    _infer_type = "v.InferOutput"
    _uint8_expr = "v.instance(Uint8Array)"

    def _reference(self, name: str, *, recursive: bool) -> str:
        return f"v.lazy(() => {name}Schema)" if recursive else f"{name}Schema"

    def _emit_input_type_ref(self, name: str) -> str:
        return f"v.InferInput<typeof {name}Schema>"

    def _recursive_type_annotation(self, name: str, *, has_defaults: bool) -> str:
        if has_defaults:
            return f": v.GenericSchema<{name}Input, {name}>"
        return f": v.GenericSchema<{name}>"

    def _emit_object_decl(
        self,
        name: str,
        obj: ObjectType,
        *,
        recursive: bool = False,
        has_defaults: bool = False,
    ) -> list[str]:
        annotation = self._recursive_type_annotation(name, has_defaults=has_defaults) if recursive else ""
        ctor = self._object_constructor(closed=obj.closed)
        fields: list[str] = []
        for field_name, field_type in obj.fields.items():
            res = resolve_parameter_node(field_name, field_type)
            expr = self._render_field_expr(
                res.base_type,
                res.constraints,
                optional=field_name in obj.optional_fields,
                default_present=field_name in obj.defaults,
                default_value=obj.defaults.get(field_name),
            )
            key = field_name if field_name.isidentifier() else encode_json(field_name)
            fields.append(f"  {key}: {expr},")
        if not fields:
            return [f"export const {name}Schema{annotation} = {ctor}({{}});"]
        inner = "\n".join(fields)
        return [f"export const {name}Schema{annotation} = {ctor}({{\n{inner}\n}});"]

    def _wrap_optional(self, expr: str) -> str:
        return f"v.optional({expr})"

    def _wrap_default(self, expr: str, default: object) -> str:
        encoded = encode_json(default)
        if isinstance(default, (list, dict)):
            return f"v.optional({expr}, () => ({encoded}))"
        return f"v.optional({expr}, {encoded})"

    def _render_record(self, key_expr: str, value_expr: str) -> str:
        return f"v.record({key_expr}, {value_expr})"

    def _primitive_expr(self, node: PrimitiveType) -> str:
        return _VALIBOT_FORMATS.get((node.kind, node.format)) or super()._primitive_expr(node)

    def _render_union(self, node: UnionType) -> str:
        values = [variant.value for variant in node.variants if isinstance(variant, LiteralType)]
        if values and len(values) == len(node.variants) and all(isinstance(value, str) for value in values):
            return f"v.picklist({encode_json(values)})"
        return super()._render_union(node)

    def _apply_constraints(self, base: str, constraints: Sequence[tuple[str, object]]) -> str:
        if not constraints:
            return base
        actions: list[str] = []
        for key, value in constraints:
            fn = _VALIBOT_CONSTRAINTS.get(key)
            if fn is not None:
                actions.append(f"v.{fn}({encode_json(value)})")
            elif key == "pattern":
                escaped = re.sub(r"\\.|/", lambda m: r"\/" if m.group(0) == "/" else m.group(0), str(value))
                actions.append(f"v.regex(/{escaped}/)")
            elif key == "unique_items" and value is True:
                self._needs_unique_helper = True
                actions.append('v.check((items) => __vtbUniqueItems(items), "Array items must be unique")')
        if not actions:
            return base
        if base.startswith("v.pipe(") and base.endswith(")"):
            return f"{base[:-1]}, {', '.join(actions)})"
        return f"v.pipe({base}, {', '.join(actions)})"
