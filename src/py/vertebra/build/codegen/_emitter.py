"""Shared SchemaEmitter base class for schema and client generators."""

import math
import re
from collections.abc import Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar

from vertebra.build.codegen._ir import (
    AnnotatedType,
    ArrayType,
    GenericType,
    LiteralType,
    NamedTypeRef,
    ObjectType,
    PrimitiveType,
    TupleType,
    TypeNode,
    UnionType,
    UnknownType,
)
from vertebra.build.codegen._json_schema import (
    json_schema_to_type_node,
    resolve_parameter_node,
)
from vertebra.build.codegen.metadata import normalize_components, visible_parameters
from vertebra.utils.serializers import encode_json

if TYPE_CHECKING:
    from vertebra.build.codegen.metadata import RouteMetadata

__all__ = (
    "SchemaEmitter",
    "_BaseValidatorEmitter",
    "allocate_safe_ts_identifier",
    "sanitize_ts_identifier",
)


class SchemaEmitter:
    """Base schema emitter tracking declared named object types across routes and IR trees."""

    __slots__ = ("_declared",)

    def __init__(self, declared: dict[str, ObjectType] | None = None) -> None:
        """Initialize the emitter with optional pre-declared types."""
        self._declared: dict[str, ObjectType] = declared if declared is not None else {}

    @property
    def declared(self) -> dict[str, ObjectType]:
        """Return the dictionary of declared named ObjectType instances."""
        return self._declared

    @declared.setter
    def declared(self, value: dict[str, ObjectType]) -> None:
        """Set the dictionary of declared named ObjectType instances."""
        self._declared = value

    def reset(self) -> None:
        """Clear all declared named types."""
        self._declared.clear()

    def _collect_objects(self, node: TypeNode) -> None:
        """Recursively collect named ObjectType instances from a TypeNode IR subtree."""
        if isinstance(node, ObjectType) and node.name:
            self._declared.setdefault(node.name, node)
        for child in node.iter_children():
            self._collect_objects(child)

    def _collect_named_types(self, nodes: Iterable[TypeNode]) -> None:
        """Collect named ObjectType instances across an iterable of TypeNodes."""
        for node in nodes:
            self._collect_objects(node)

    def _collect_route_objects(self, routes: Iterable["RouteMetadata"]) -> list["RouteMetadata"]:
        """Normalize components and collect named objects across visible route parameters and payloads."""
        route_list = normalize_components(routes)
        for route in route_list:
            for resolution in visible_parameters(route):
                self._collect_objects(resolution.base_type)
            self._collect_objects(route.return_type)
            if route.receive_schema is not None:
                self._collect_objects(route.receive_schema)
            if route.send_schema is not None:
                self._collect_objects(route.send_schema)
        return route_list

    def _dependency_order(self) -> list[str]:
        """Order named models so nested validator declarations exist before use."""
        visiting: set[str] = set()
        completed: set[str] = set()
        ordered: list[str] = []

        def visit_child(node: TypeNode) -> None:
            if isinstance(node, (ObjectType, NamedTypeRef)) and node.name and node.name in self._declared:
                visit(node.name)
            else:
                for child in node.iter_children():
                    visit_child(child)

        def visit(name: str) -> None:
            if name in completed or name in visiting:
                return
            visiting.add(name)
            for child in self._declared[name].iter_children():
                visit_child(child)
            visiting.remove(name)
            completed.add(name)
            ordered.append(name)

        for name in sorted(self._declared):
            visit(name)
        return ordered

    def _declared_reference_graph(self) -> dict[str, set[str]]:
        """Build a directed adjacency map of declared object references."""
        graph: dict[str, set[str]] = {name: set() for name in self._declared}

        def collect_refs(node: TypeNode, target: set[str]) -> None:
            if isinstance(node, (ObjectType, NamedTypeRef)) and node.name and node.name in self._declared:
                target.add(node.name)
                return
            for child in node.iter_children():
                collect_refs(child, target)

        for name, obj in self._declared.items():
            refs = graph[name]
            for child in obj.iter_children():
                collect_refs(child, refs)
        return graph

    def _recursive_info(self) -> tuple[set[str], set[tuple[str, str]]]:
        """Compute recursive component names and recursive directed edges via reachability."""
        graph = self._declared_reference_graph()
        reachable: dict[str, set[str]] = {}
        for start in graph:
            seen: set[str] = set()
            stack = list(graph[start])
            while stack:
                current = stack.pop()
                if current in seen:
                    continue
                seen.add(current)
                stack.extend(graph.get(current, ()))
            reachable[start] = seen

        recursive_names = {name for name, targets in reachable.items() if name in targets}
        recursive_edges: set[tuple[str, str]] = set()
        for src, dsts in graph.items():
            for dst in dsts:
                if dst == src or src in reachable.get(dst, ()):
                    recursive_edges.add((src, dst))
        return recursive_names, recursive_edges


def sanitize_ts_identifier(raw: str) -> str:
    """Normalize an arbitrary route name or segment into a valid, non-keyword TypeScript identifier."""
    cleaned = _TS_NON_IDENT_RE.sub("_", raw)
    if not raw.startswith("_"):
        cleaned = cleaned.lstrip("_")
    if not raw.endswith("_"):
        cleaned = cleaned.rstrip("_")
    if not cleaned or cleaned.strip("_") == "":
        return "_route"
    if cleaned[0].isdigit():
        cleaned = f"_{cleaned}"
    if cleaned in _TS_RESERVED_KEYWORDS:
        cleaned = f"_{cleaned}"
    return cleaned


def allocate_safe_ts_identifier(raw: str, used: set[str]) -> str:
    """Return a collision-free valid TypeScript identifier derived from ``raw`` and record it in ``used``."""
    base = sanitize_ts_identifier(raw)
    candidate = base
    suffix = 2
    while candidate in used:
        candidate = f"{base}_{suffix}"
        suffix += 1
    used.add(candidate)
    return candidate


class _BaseValidatorEmitter(SchemaEmitter):
    """Shared TypeScript schema validator generator base used by Zod and Valibot emitters."""

    __slots__ = ("_current_decl", "_needs_unique_helper", "_recursive_edges", "_recursive_names")

    _import_line: ClassVar[str]
    _prefix: ClassVar[str]
    _infer_type: ClassVar[str]
    _uint8_expr: ClassVar[str]

    def __init__(self, declared: dict[str, ObjectType] | None = None) -> None:
        super().__init__(declared)
        self._recursive_names: set[str] = set()
        self._recursive_edges: set[tuple[str, str]] = set()
        self._current_decl: str | None = None
        self._needs_unique_helper: bool = False

    def generate(self, routes: Iterable["RouteMetadata"]) -> str:
        """Render a complete TypeScript module exporting validation schemas."""
        self._needs_unique_helper = False
        route_list = self._collect_route_objects(routes)
        self._recursive_names, self._recursive_edges = self._recursive_info()
        recursive_defaults = self._recursive_has_defaults()

        body_lines: list[str] = []
        for name in self._dependency_order():
            obj = self._declared[name]
            is_recursive = name in self._recursive_names
            has_defaults = recursive_defaults.get(name, False)
            if is_recursive:
                body_lines.extend(
                    self._emit_structural_aliases(
                        name, obj, with_input=has_defaults, recursive_defaults=recursive_defaults
                    )
                )
                body_lines.append("")
            self._current_decl = name
            try:
                body_lines.extend(self._emit_object_decl(name, obj, recursive=is_recursive, has_defaults=has_defaults))
            finally:
                self._current_decl = None
            if not is_recursive:
                body_lines.append(self._emit_type_alias(name))
            body_lines.append("")

        route_list.sort(key=lambda r: r.operation_id)
        used_safe_ids: set[str] = set()
        for route in route_list:
            safe_id = allocate_safe_ts_identifier(route.operation_id, used_safe_ids)
            resolutions = visible_parameters(route)
            fields: list[str] = []
            for res in resolutions:
                expr = self._render_field_expr(
                    res.base_type,
                    res.constraints,
                    optional=not res.required,
                    default_present=False,
                    default_value=None,
                )
                prop_key = res.external_name if res.external_name.isidentifier() else encode_json(res.external_name)
                fields.append(f"{prop_key}: {expr}")
            body_lines.append(f"export const {safe_id}Params = {self._prefix}.object({{{', '.join(fields)}}});")
            body_lines.append(f"export const {safe_id}Response = {self._node_to_expr(route.return_type, ())};")
            if route.receive_schema is not None and not isinstance(route.receive_schema, UnknownType):
                body_lines.append(f"export const {safe_id}Receive = {self._node_to_expr(route.receive_schema, ())};")
            if route.send_schema is not None and not isinstance(route.send_schema, UnknownType):
                body_lines.append(f"export const {safe_id}Send = {self._node_to_expr(route.send_schema, ())};")
            body_lines.append("")

        header = ["// DO NOT EDIT: generated by Vertebra route codegen.", self._import_line, ""]
        if self._needs_unique_helper:
            header.extend(_UNIQUE_ITEMS_HELPER_LINES)
            header.append("")
        return "\n".join([*header, *body_lines]).strip() + "\n"

    def emit_schema(self, name: str, schema: TypeNode | dict[str, Any]) -> str:
        """Render a named validation schema from a TypeNode or JSON Schema dictionary."""
        self._needs_unique_helper = False
        if isinstance(schema, dict):
            defs = schema.get("$defs") or schema.get("definitions") or {}
            if isinstance(defs, dict):
                for def_name, def_schema in defs.items():
                    if isinstance(def_schema, dict):
                        def_node = json_schema_to_type_node(def_schema, name=def_name, root=schema)
                        if isinstance(def_node, ObjectType):
                            self._declared[def_name] = def_node
            node = json_schema_to_type_node(schema, name=schema.get("title") or name, root=schema)
            target_name = schema.get("title") or name
        else:
            node = schema
            target_name = name

        self._collect_objects(node)
        if isinstance(node, ObjectType):
            schema_name = node.name or target_name
            self._declared[schema_name] = node
        self._recursive_names, self._recursive_edges = self._recursive_info()
        recursive_defaults = self._recursive_has_defaults()

        body_lines: list[str] = []
        for declared_name in self._dependency_order():
            if isinstance(node, ObjectType) and declared_name == (node.name or target_name):
                continue
            obj = self._declared[declared_name]
            is_recursive = declared_name in self._recursive_names
            has_defaults = recursive_defaults.get(declared_name, False)
            if is_recursive:
                body_lines.extend(
                    self._emit_structural_aliases(
                        declared_name, obj, with_input=has_defaults, recursive_defaults=recursive_defaults
                    )
                )
                body_lines.append("")
            self._current_decl = declared_name
            try:
                body_lines.extend(
                    self._emit_object_decl(declared_name, obj, recursive=is_recursive, has_defaults=has_defaults)
                )
            finally:
                self._current_decl = None
            if not is_recursive:
                body_lines.append(self._emit_type_alias(declared_name))
            body_lines.append("")

        if isinstance(node, ObjectType):
            schema_name = node.name or target_name
            is_recursive = schema_name in self._recursive_names
            has_defaults = recursive_defaults.get(schema_name, False)
            if is_recursive:
                body_lines.extend(
                    self._emit_structural_aliases(
                        schema_name, node, with_input=has_defaults, recursive_defaults=recursive_defaults
                    )
                )
                body_lines.append("")
            self._current_decl = schema_name
            try:
                body_lines.extend(
                    self._emit_object_decl(schema_name, node, recursive=is_recursive, has_defaults=has_defaults)
                )
            finally:
                self._current_decl = None
            if not is_recursive:
                body_lines.append(self._emit_type_alias(schema_name))
        else:
            body_lines.append(f"export const {target_name}Schema = {self._node_to_expr(node)};")
            body_lines.append(self._emit_type_alias(target_name))

        header = ["// DO NOT EDIT: generated by Vertebra route codegen.", self._import_line, ""]
        if self._needs_unique_helper:
            header.extend(_UNIQUE_ITEMS_HELPER_LINES)
            header.append("")
        return "\n".join([*header, *body_lines]).strip() + "\n"

    def _recursive_has_defaults(self) -> dict[str, bool]:
        """Determine whether each declared object (or any object it transitively references) has defaults."""
        graph = self._declared_reference_graph()
        direct_defaults = {name: bool(obj.defaults) for name, obj in self._declared.items()}
        result: dict[str, bool] = {}
        for name in self._declared:
            if direct_defaults[name]:
                result[name] = True
                continue
            seen: set[str] = set()
            stack = list(graph.get(name, ()))
            found = False
            while stack:
                curr = stack.pop()
                if curr in seen:
                    continue
                seen.add(curr)
                if direct_defaults.get(curr, False):
                    found = True
                    break
                stack.extend(graph.get(curr, ()))
            result[name] = found
        return result

    def _emit_input_type_ref(self, name: str) -> str:
        """Return the TypeScript input type expression for a non-recursive declared schema with defaults."""
        return name

    def _emit_structural_aliases(
        self,
        name: str,
        obj: ObjectType,
        *,
        with_input: bool,
        recursive_defaults: Mapping[str, bool],
    ) -> list[str]:
        """Emit explicit structural TypeScript type aliases for recursive object schemas."""
        lines: list[str] = []
        if with_input:
            input_fields: list[str] = []
            for field_name, field_type in obj.fields.items():
                is_optional = field_name in obj.optional_fields or field_name in obj.defaults
                opt_mark = "?" if is_optional else ""
                key = field_name if field_name.isidentifier() else encode_json(field_name)
                field_ts = self._structural_ts(field_type, input_mode=True, recursive_defaults=recursive_defaults)
                input_fields.append(f"  {key}{opt_mark}: {field_ts};")
            if input_fields:
                lines.append(f"export type {name}Input = {{\n" + "\n".join(input_fields) + "\n};")
            else:
                lines.append(f"export type {name}Input = Record<string, never>;")

        output_fields: list[str] = []
        for field_name, field_type in obj.fields.items():
            is_optional = field_name in obj.optional_fields and field_name not in obj.defaults
            opt_mark = "?" if is_optional else ""
            key = field_name if field_name.isidentifier() else encode_json(field_name)
            field_ts = self._structural_ts(field_type, input_mode=False, recursive_defaults=recursive_defaults)
            output_fields.append(f"  {key}{opt_mark}: {field_ts};")
        if output_fields:
            lines.append(f"export type {name} = {{\n" + "\n".join(output_fields) + "\n};")
        else:
            lines.append(f"export type {name} = Record<string, never>;")
        return lines

    def _structural_ts(
        self,
        node: TypeNode,
        *,
        input_mode: bool,
        recursive_defaults: Mapping[str, bool],
    ) -> str:
        """Render a TypeScript type expression for a structural alias, mapping recursive refs appropriately."""
        if isinstance(node, AnnotatedType):
            return self._structural_ts(node.base, input_mode=input_mode, recursive_defaults=recursive_defaults)
        if isinstance(node, NamedTypeRef):
            if input_mode and node.name in self._declared and recursive_defaults.get(node.name, False):
                if node.name in self._recursive_names:
                    return f"{node.name}Input"
                return self._emit_input_type_ref(node.name)
            return node.name
        if isinstance(node, ObjectType):
            if node.name and node.name in self._declared:
                if input_mode and recursive_defaults.get(node.name, False):
                    if node.name in self._recursive_names:
                        return f"{node.name}Input"
                    return self._emit_input_type_ref(node.name)
                return node.name
            parts = ["{"]
            for field_name, field_type in node.fields.items():
                is_opt = (
                    field_name in node.optional_fields or field_name in node.defaults
                    if input_mode
                    else field_name in node.optional_fields and field_name not in node.defaults
                )
                opt_mark = "?" if is_opt else ""
                key = field_name if field_name.isidentifier() else encode_json(field_name)
                field_ts = self._structural_ts(field_type, input_mode=input_mode, recursive_defaults=recursive_defaults)
                parts.append(f"{key}{opt_mark}: {field_ts};")
            parts.append("}")
            return " ".join(parts)
        if isinstance(node, ArrayType):
            inner = self._structural_ts(node.item, input_mode=input_mode, recursive_defaults=recursive_defaults)
            return f"({inner})[]" if isinstance(node.item, UnionType) else f"{inner}[]"
        if isinstance(node, TupleType):
            rendered_items = (
                self._structural_ts(i, input_mode=input_mode, recursive_defaults=recursive_defaults) for i in node.items
            )
            return f"[{', '.join(rendered_items)}]"
        if isinstance(node, UnionType):
            return " | ".join(
                self._structural_ts(v, input_mode=input_mode, recursive_defaults=recursive_defaults)
                for v in node.variants
            )
        if isinstance(node, GenericType):
            if node.name in {"Set", "ReadonlySet"} and node.params:
                inner = self._structural_ts(
                    node.params[0], input_mode=input_mode, recursive_defaults=recursive_defaults
                )
                return f"Set<{inner}>"
            if node.name == "Record" and len(node.params) == 2:
                k = self._structural_ts(node.params[0], input_mode=input_mode, recursive_defaults=recursive_defaults)
                v = self._structural_ts(node.params[1], input_mode=input_mode, recursive_defaults=recursive_defaults)
                return f"Record<{k}, {v}>"
            return node.to_typescript()
        return node.to_typescript()

    def _emit_type_alias(self, name: str) -> str:
        return f"export type {name} = {self._infer_type}<typeof {name}Schema>;"

    def _recursive_type_annotation(self, name: str, *, has_defaults: bool) -> str:
        """Return an optional TypeScript type annotation for a recursive schema declaration."""
        _ = (name, has_defaults)
        return ""

    def _emit_object_decl(
        self,
        name: str,
        obj: ObjectType,
        *,
        recursive: bool = False,
        has_defaults: bool = False,
    ) -> list[str]:
        annotation = self._recursive_type_annotation(name, has_defaults=has_defaults) if recursive else ""
        return [f"export const {name}Schema{annotation} = {self._render_inline_object(obj)};"]

    def _render_field_expr(
        self,
        base_type: TypeNode,
        constraints: Sequence[tuple[str, object]],
        *,
        optional: bool,
        default_present: bool,
        default_value: object,
    ) -> str:
        """Render a single object or parameter field expression with constraints, optionality, and defaults."""
        non_default_constraints: list[tuple[str, object]] = []
        resolved_default_present = default_present
        resolved_default_value = default_value
        for key, value in constraints:
            if key == "default":
                if not resolved_default_present:
                    resolved_default_present = True
                    resolved_default_value = value
            else:
                non_default_constraints.append((key, value))

        expr = self._node_to_expr(base_type, non_default_constraints)
        if resolved_default_present:
            _validate_default_value(resolved_default_value, base_type, self._declared)
            return self._wrap_default(expr, resolved_default_value)
        if optional:
            return self._wrap_optional(expr)
        return expr

    def _render_inline_object(self, obj: ObjectType) -> str:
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
            fields.append(f"{key}: {expr}")
        ctor = self._object_constructor(closed=obj.closed)
        return f"{ctor}({{{', '.join(fields)}}})"

    def _object_constructor(self, *, closed: bool) -> str:
        return f"{self._prefix}.strictObject" if closed else f"{self._prefix}.object"

    def _reference(self, name: str, *, recursive: bool) -> str:
        """Render a reference to a declared schema identifier."""
        _ = recursive
        return f"{name}Schema"

    def _is_recursive_reference(self, target_name: str) -> bool:
        if self._current_decl is None:
            return False
        return (self._current_decl, target_name) in self._recursive_edges

    def _node_to_expr(self, node: TypeNode, extra_constraints: Sequence[tuple[str, object]] = ()) -> str:
        p = self._prefix
        if isinstance(node, AnnotatedType):
            res = resolve_parameter_node("_", node)
            return self._node_to_expr(res.base_type, (*extra_constraints, *res.constraints))
        if (isinstance(node, ObjectType) and node.name and node.name in self._declared) or isinstance(
            node, NamedTypeRef
        ):
            ref_name = node.name
            assert ref_name is not None
            base = self._reference(ref_name, recursive=self._is_recursive_reference(ref_name))
        elif isinstance(node, ObjectType):
            base = self._render_inline_object(node)
        elif isinstance(node, PrimitiveType):
            base = self._primitive_expr(node)
        elif isinstance(node, ArrayType):
            base = f"{p}.array({self._node_to_expr(node.item)})"
        elif isinstance(node, TupleType):
            base = f"{p}.tuple([{', '.join(self._node_to_expr(item) for item in node.items)}])"
        elif isinstance(node, UnionType):
            base = self._render_union(node)
        elif isinstance(node, LiteralType):
            base = f"{p}.literal({encode_json(node.value)})"
        elif isinstance(node, GenericType):
            if node.name in {"Set", "ReadonlySet"} and node.params:
                base = f"{p}.set({self._node_to_expr(node.params[0])})"
            elif node.name == "Record" and len(node.params) == 2:
                base = self._render_record(
                    self._node_to_expr(node.params[0]),
                    self._node_to_expr(node.params[1]),
                )
            else:
                base = f"{p}.unknown()"
        else:
            base = f"{p}.unknown()"
        return self._apply_constraints(base, extra_constraints)

    def _primitive_expr(self, node: PrimitiveType) -> str:
        """Render a scalar validator from its kind, ignoring ``format``."""
        p = self._prefix
        return {
            "string": f"{p}.string()",
            "number": f"{p}.number()",
            "boolean": f"{p}.boolean()",
            "null": f"{p}.null()",
            "Uint8Array": self._uint8_expr,
        }.get(node.kind, f"{p}.unknown()")

    def _render_union(self, node: UnionType) -> str:
        """Render a union validator over every variant."""
        return f"{self._prefix}.union([{', '.join(self._node_to_expr(variant) for variant in node.variants)}])"

    def _wrap_optional(self, expr: str) -> str:
        raise NotImplementedError

    def _wrap_default(self, expr: str, default: object) -> str:
        raise NotImplementedError

    def _render_record(self, key_expr: str, value_expr: str) -> str:
        raise NotImplementedError

    def _apply_constraints(self, base: str, constraints: Sequence[tuple[str, object]]) -> str:
        raise NotImplementedError


_DECIMAL_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?$")

_UNIQUE_ITEMS_HELPER_LINES: tuple[str, ...] = (
    "function __vtbStableStringify(value: unknown): string {",
    '  if (value === null || typeof value !== "object") {',
    "    return JSON.stringify(value);",
    "  }",
    "  if (Array.isArray(value)) {",
    '    return `[${value.map(__vtbStableStringify).join(",")}]`;',
    "  }",
    "  const entries = Object.entries(value as Record<string, unknown>).sort(([a], [b]) => a.localeCompare(b));",
    '  return `{${entries.map(([k, v]) => `${JSON.stringify(k)}:${__vtbStableStringify(v)}`).join(",")}}`;',
    "}",
    "",
    "function __vtbUniqueItems(items: readonly unknown[]): boolean {",
    "  const seen = new Set<string>();",
    "  for (const item of items) {",
    "    const key = __vtbStableStringify(item);",
    "    if (seen.has(key)) {",
    "      return false;",
    "    }",
    "    seen.add(key);",
    "  }",
    "  return true;",
    "}",
)


def _validate_default_value(
    value: object,
    node: TypeNode,
    declared: dict[str, ObjectType],
    *,
    _seen_refs: frozenset[str] = frozenset(),
) -> None:
    """Validate that a literal default value matches *node* before emitting validator code."""
    if isinstance(node, AnnotatedType):
        _validate_default_value(value, node.base, declared, _seen_refs=_seen_refs)
        return
    if isinstance(node, UnknownType):
        return
    if isinstance(node, NamedTypeRef):
        target = declared.get(node.name)
        if target is not None and node.name not in _seen_refs:
            _validate_default_value(value, target, declared, _seen_refs=_seen_refs | {node.name})
        return
    if isinstance(node, PrimitiveType):
        if node.kind == "null":
            if value is not None:
                msg = f"Invalid default {value!r} for null type"
                raise ValueError(msg)
            return
        if node.kind == "boolean":
            if not isinstance(value, bool):
                msg = f"Invalid default {value!r} for boolean type"
                raise ValueError(msg)
            return
        if node.kind == "number":
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
                msg = f"Invalid default {value!r} for number type"
                raise ValueError(msg)
            if node.format == "integer" and not isinstance(value, int):
                msg = f"Invalid default {value!r} for integer type"
                raise ValueError(msg)
            return
        if node.kind == "string":
            if not isinstance(value, str):
                msg = f"Invalid default {value!r} for string type"
                raise ValueError(msg)
            if node.format == "decimal" and not _DECIMAL_RE.fullmatch(value):
                msg = f"Invalid decimal default {value!r}"
                raise ValueError(msg)
            return
        return
    if isinstance(node, LiteralType):
        if value != node.value or type(value) is not type(node.value):
            msg = f"Invalid default {value!r} for literal {node.value!r}"
            raise ValueError(msg)
        return
    if isinstance(node, UnionType):
        for variant in node.variants:
            try:
                _validate_default_value(value, variant, declared, _seen_refs=_seen_refs)
            except ValueError:
                continue
            else:
                return
        msg = f"Invalid default {value!r} for union type"
        raise ValueError(msg)
    if isinstance(node, ArrayType):
        if not isinstance(value, list):
            msg = f"Invalid default {value!r} for array type"
            raise ValueError(msg)
        for item in value:
            _validate_default_value(item, node.item, declared, _seen_refs=_seen_refs)
        return
    if isinstance(node, TupleType):
        if not isinstance(value, (list, tuple)) or len(value) != len(node.items):
            msg = f"Invalid default {value!r} for tuple type"
            raise ValueError(msg)
        for item, item_node in zip(value, node.items, strict=True):
            _validate_default_value(item, item_node, declared, _seen_refs=_seen_refs)
        return
    if isinstance(node, ObjectType):
        if not isinstance(value, dict):
            msg = f"Invalid default {value!r} for object type"
            raise ValueError(msg)
        if node.closed:
            extra = set(value) - set(node.fields)
            if extra:
                msg = f"Invalid default {value!r}: unexpected keys {sorted(extra)!r} for closed object"
                raise ValueError(msg)
        for field_name, field_node in node.fields.items():
            if field_name in value:
                _validate_default_value(value[field_name], field_node, declared, _seen_refs=_seen_refs)
            elif field_name not in node.optional_fields and field_name not in node.defaults:
                msg = f"Invalid default {value!r}: missing required field {field_name!r}"
                raise ValueError(msg)
        return
    if isinstance(node, GenericType) and node.name == "Record" and len(node.params) == 2:
        if not isinstance(value, dict):
            msg = f"Invalid default {value!r} for Record type"
            raise ValueError(msg)
        for k, v in value.items():
            _validate_default_value(k, node.params[0], declared, _seen_refs=_seen_refs)
            _validate_default_value(v, node.params[1], declared, _seen_refs=_seen_refs)


_TS_NON_IDENT_RE = re.compile(r"[^A-Za-z0-9_]+")
_TS_RESERVED_KEYWORDS: frozenset[str] = frozenset(
    {
        "any",
        "as",
        "async",
        "await",
        "bigint",
        "boolean",
        "break",
        "case",
        "catch",
        "class",
        "const",
        "continue",
        "debugger",
        "default",
        "delete",
        "do",
        "else",
        "enum",
        "export",
        "extends",
        "false",
        "finally",
        "for",
        "function",
        "if",
        "implements",
        "import",
        "in",
        "instanceof",
        "interface",
        "intrinsic",
        "let",
        "never",
        "new",
        "null",
        "number",
        "object",
        "package",
        "private",
        "protected",
        "public",
        "return",
        "static",
        "string",
        "super",
        "switch",
        "symbol",
        "this",
        "throw",
        "true",
        "try",
        "typeof",
        "undefined",
        "unknown",
        "var",
        "void",
        "while",
        "with",
        "yield",
    }
)
