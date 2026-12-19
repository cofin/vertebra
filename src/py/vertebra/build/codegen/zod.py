"""Zod 4 TypeScript validation schema generator with Litestar v2/v3 marker and JSON Schema support."""

import re
from collections.abc import Sequence

from vertebra.build.codegen._emitter import _BaseValidatorEmitter
from vertebra.build.codegen._ir import LiteralType, PrimitiveType, UnionType
from vertebra.utils.serializers import encode_json

__all__ = ("ZodGenerator",)

_ZOD_CONSTRAINTS: dict[str, str] = {
    "ge": "gte",
    "gt": "gt",
    "le": "lte",
    "lt": "lt",
    "multiple_of": "multipleOf",
    "min_length": "min",
    "max_length": "max",
    "min_items": "min",
    "max_items": "max",
}

_ZOD_FORMATS: dict[tuple[str, str], str] = {
    ("number", "integer"): "z.int()",
    ("string", "uuid"): "z.uuid()",
    ("string", "date-time"): "z.iso.datetime({ offset: true, local: true })",
    ("string", "date"): "z.iso.date()",
    ("string", "time"): "z.iso.time()",
    ("string", "duration"): "z.iso.duration()",
    ("string", "decimal"): r"z.string().regex(/^[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?$/)",
}
"""Zod 4 validators for formatted scalars; aware and naive msgspec datetimes both validate."""


class ZodGenerator(_BaseValidatorEmitter):
    """Generate Zod 4 schemas from RouteMetadata, TypeNode IR, or JSON Schema dictionaries."""

    __slots__ = ()

    _import_line = 'import { z } from "zod";'
    _prefix = "z"
    _infer_type = "z.infer"
    _uint8_expr = "z.instanceof(Uint8Array)"

    def _reference(self, name: str, *, recursive: bool) -> str:
        return f"z.lazy(() => {name}Schema)" if recursive else f"{name}Schema"

    def _emit_input_type_ref(self, name: str) -> str:
        return f"z.input<typeof {name}Schema>"

    def _recursive_type_annotation(self, name: str, *, has_defaults: bool) -> str:
        if has_defaults:
            return f": z.ZodType<{name}, {name}Input>"
        return f": z.ZodType<{name}>"

    def _wrap_optional(self, expr: str) -> str:
        return f"{expr}.optional()"

    def _wrap_default(self, expr: str, default: object) -> str:
        encoded = encode_json(default)
        if isinstance(default, (list, dict)):
            return f"{expr}.default(() => ({encoded}))"
        return f"{expr}.default({encoded})"

    def _render_record(self, key_expr: str, value_expr: str) -> str:
        return f"z.record({key_expr}, {value_expr})"

    def _primitive_expr(self, node: PrimitiveType) -> str:
        return _ZOD_FORMATS.get((node.kind, node.format)) or super()._primitive_expr(node)

    def _render_union(self, node: UnionType) -> str:
        values = [variant.value for variant in node.variants if isinstance(variant, LiteralType)]
        if values and len(values) == len(node.variants) and all(isinstance(value, str) for value in values):
            return f"z.enum({encode_json(values)})"
        return super()._render_union(node)

    def _apply_constraints(self, base: str, constraints: Sequence[tuple[str, object]]) -> str:
        result = base
        for key, value in constraints:
            method = _ZOD_CONSTRAINTS.get(key)
            if method is not None:
                result += f".{method}({encode_json(value)})"
            elif key == "pattern":
                escaped = re.sub(r"\\.|/", lambda m: r"\/" if m.group(0) == "/" else m.group(0), str(value))
                result += f".regex(/{escaped}/)"
            elif key == "unique_items" and value is True:
                self._needs_unique_helper = True
                result += '.refine(__vtbUniqueItems, { message: "Array items must be unique" })'
        return result
