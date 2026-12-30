"""Shared SchemaEmitter base class for schema and client generators."""

import math
import re
import typing
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar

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
    format_ts_property_key,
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
    "CHANNEL_PATH_PARAM_RE",
    "DECIMAL_PATTERN",
    "DECIMAL_RE",
    "STREAM_ORIGINS",
    "SchemaEmitter",
    "allocate_safe_ts_identifier",
    "escape_js_regex_slashes",
    "extract_path_params",
    "format_ts_property_key",
    "render_path_params_ts",
    "render_ts_path_interpolation_runtime",
    "render_type_node_ts",
    "sanitize_ts_identifier",
    "unwrap_annotated",
)

STREAM_ORIGINS: frozenset[Any] = frozenset(
    {
        AsyncIterator,
        AsyncIterable,
        AsyncGenerator,
        typing.AsyncIterator,
        typing.AsyncIterable,
        typing.AsyncGenerator,
    }
)
DECIMAL_PATTERN: str = r"^[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:[eE][+-]?\d+)?$"
DECIMAL_RE: re.Pattern[str] = re.compile(DECIMAL_PATTERN)
_JS_REGEX_SLASH_RE: re.Pattern[str] = re.compile(r"\\.|/")


def escape_js_regex_slashes(pattern: str) -> str:
    """Escape unescaped ``/`` characters in a pattern embedded inside a JS regex literal."""
    return _JS_REGEX_SLASH_RE.sub(lambda m: r"\/" if m.group(0) == "/" else m.group(0), pattern)


_BASE_PATH_PARAM_SOURCE = (
    r"\{(\*?)([A-Za-z_][A-Za-z0-9_]*)(?::([A-Za-z0-9_]+))?\}"
    r"|<([A-Za-z0-9_]+:)?([A-Za-z_][A-Za-z0-9_]*)>"
    r"|:([A-Za-z_][A-Za-z0-9_]*)(?=/|$)"
)
_CHANNEL_PATH_PARAM_SOURCE = _BASE_PATH_PARAM_SOURCE + r"|\*([A-Za-z_][A-Za-z0-9_]*)(?=/|$)"
_PATH_PARAM_RE = re.compile(_BASE_PATH_PARAM_SOURCE)
CHANNEL_PATH_PARAM_RE = re.compile(_CHANNEL_PATH_PARAM_SOURCE)
_ROUTE_NUMERIC_PARAM_TYPES: frozenset[str] = frozenset({"int", "i64", "u64", "float", "f64", "number"})
_BOOLEAN_PARAM_TYPES: frozenset[str] = frozenset({"bool", "boolean"})
_TS_ROUTE_PARAM_PATTERN = _BASE_PATH_PARAM_SOURCE.replace("/", r"\/")
_TS_CHANNEL_PARAM_PATTERN = _CHANNEL_PATH_PARAM_SOURCE.replace("/", r"\/")


def extract_path_params(
    path: str,
    *,
    include_bare_star: bool = False,
    numeric_types: frozenset[str] = _ROUTE_NUMERIC_PARAM_TYPES,
) -> list[tuple[str, str]]:
    """Extract ordered unique ``(param_name, ts_type)`` pairs from a URL or channel path template."""
    pattern = CHANNEL_PATH_PARAM_RE if include_bare_star else _PATH_PARAM_RE
    params: dict[str, str] = {}
    for match in pattern.finditer(path):
        curly_name = match.group(2)
        curly_type = match.group(3)
        angle_type = match.group(4)
        angle_name = match.group(5)
        colon_name = match.group(6)
        bare_star_name = match.group(7) if include_bare_star else None
        if colon_name and match.start() > 0 and path[match.start() - 1] != "/":
            continue
        if bare_star_name and match.start() > 0 and path[match.start() - 1] != "/":
            continue
        name = curly_name or angle_name or colon_name or bare_star_name
        if not name:
            continue
        raw_type = (curly_type or (angle_type[:-1] if angle_type else "") or "").lower()
        if raw_type in numeric_types:
            ts_type = "number"
        elif raw_type in _BOOLEAN_PARAM_TYPES:
            ts_type = "boolean"
        else:
            ts_type = "string"
        params.setdefault(name, ts_type)
    return list(params.items())


def render_path_params_ts(params: Sequence[tuple[str, str]]) -> str:
    """Render a readonly TypeScript parameter object type (or ``Record<never, never>``)."""
    if not params:
        return "Record<never, never>"
    fields = "; ".join(f"readonly {format_ts_property_key(name)}: {ts_type}" for name, ts_type in params)
    return f"{{ {fields} }}"


def render_ts_path_interpolation_runtime(
    *,
    pattern_name: str,
    decode_fn_name: str,
    interpolate_fn_name: str,
    query_fn_name: str,
    query_type: str,
    param_label: str,
    missing_context: str,
    traversal_detail: str,
    include_bare_star: bool = False,
    expand_query_arrays: bool = False,
    multiline_pattern_decl: bool = False,
) -> tuple[str, ...]:
    """Emit shared TypeScript parameter interpolation, traversal checks, and query-encoding helpers."""
    ts_pattern = _TS_CHANNEL_PARAM_PATTERN if include_bare_star else _TS_ROUTE_PARAM_PATTERN
    pattern_lines = (
        (f"const {pattern_name} =", f"  /{ts_pattern}/g;")
        if multiline_pattern_decl
        else (f"const {pattern_name} = /{ts_pattern}/g;",)
    )
    bare_star_arg = ("      bareStarName: string | undefined,",) if include_bare_star else ()
    prefix_guard = (
        '      if ((colonName || bareStarName) && offset > 0 && full[offset - 1] !== "/") {'
        if include_bare_star
        else '      if (colonName && offset > 0 && full[offset - 1] !== "/") {'
    )
    param_name_line = (
        '      const paramName = curlyName ?? angleName ?? colonName ?? bareStarName ?? "";'
        if include_bare_star
        else '      const paramName = curlyName ?? angleName ?? colonName ?? "";'
    )
    catch_all_line = (
        '      const isCatchAll = star === "*" || Boolean(bareStarName) || curlyType === "path" || angleType === "path:";'
        if include_bare_star
        else '      const isCatchAll = star === "*" || curlyType === "path" || angleType === "path:";'
    )
    empty_catchall_lines = (
        (
            "        if (raw.length === 0) {",
            f'          throw new Error(`Invalid {param_label} "${{paramName}}": empty value is not allowed`);',
            "        }",
        )
        if include_bare_star
        else ()
    )
    query_loop_lines = (
        (
            "    if (Array.isArray(v)) {",
            "      for (const item of v) {",
            "        if (item === undefined || item === null) continue;",
            "        pairs.push(`${encodeURIComponent(k)}=${encodeURIComponent(String(item))}`);",
            "      }",
            "    } else {",
            "      pairs.push(`${encodeURIComponent(k)}=${encodeURIComponent(String(v))}`);",
            "    }",
        )
        if expand_query_arrays
        else ("    pairs.push(`${encodeURIComponent(k)}=${encodeURIComponent(String(v))}`);",)
    )
    return (
        *pattern_lines,
        "",
        f"function {decode_fn_name}(value: string): string {{",
        "  let current = value;",
        "  for (let i = 0; i < 4; i++) {",
        "    try {",
        "      const next = decodeURIComponent(current);",
        "      if (next === current) {",
        "        return current;",
        "      }",
        "      current = next;",
        "    } catch {",
        "      return current;",
        "    }",
        "  }",
        "  return current;",
        "}",
        "",
        f"function {interpolate_fn_name}(",
        "  template: string,",
        "  params?: Readonly<Record<string, string | number | boolean>>,",
        "): string {",
        "  return template.replace(",
        f"    {pattern_name},",
        "    (",
        "      match: string,",
        "      star: string | undefined,",
        "      curlyName: string | undefined,",
        "      curlyType: string | undefined,",
        "      angleType: string | undefined,",
        "      angleName: string | undefined,",
        "      colonName: string | undefined,",
        *bare_star_arg,
        "      offset: number,",
        "      full: string,",
        "    ): string => {",
        prefix_guard,
        "        return match;",
        "      }",
        param_name_line,
        "      if (!params || !Object.hasOwn(params, paramName)) {",
        f'        throw new Error(`Missing required {param_label} "${{paramName}}"{missing_context}"${{template}}"`);',
        "      }",
        "      const rawValue = params[paramName];",
        "      if (rawValue === undefined || rawValue === null) {",
        f'        throw new Error(`Missing required {param_label} "${{paramName}}"{missing_context}"${{template}}"`);',
        "      }",
        "      const raw = String(rawValue);",
        catch_all_line,
        "      if (isCatchAll) {",
        *empty_catchall_lines,
        "        const segments: string[] = [];",
        '        for (const segment of raw.split("/")) {',
        "          if (segment.length === 0) {",
        f'            throw new Error(`Invalid {param_label} "${{paramName}}": empty segment is not allowed`);',
        "          }",
        f"          const decoded = {decode_fn_name}(segment);",
        "          if (",
        '            segment === "." ||',
        '            segment === ".." ||',
        '            decoded === "." ||',
        '            decoded === ".." ||',
        '            decoded.includes("/") ||',
        '            segment.includes("\\\\") ||',
        '            segment.includes("\\0") ||',
        '            decoded.includes("\\\\") ||',
        '            decoded.includes("\\0")',
        "          ) {",
        f'            throw new Error(`Invalid {param_label} "${{paramName}}": {traversal_detail}`);',
        "          }",
        "          segments.push(encodeURIComponent(segment));",
        "        }",
        '        return segments.join("/");',
        "      }",
        f"      const decoded = {decode_fn_name}(raw);",
        "      if (",
        "        raw.length === 0 ||",
        '        raw === "." ||',
        '        raw === ".." ||',
        '        decoded === "." ||',
        '        decoded === ".." ||',
        '        raw.includes("/") ||',
        '        decoded.includes("/") ||',
        '        raw.includes("\\\\") ||',
        '        raw.includes("\\0") ||',
        '        decoded.includes("\\\\") ||',
        '        decoded.includes("\\0")',
        "      ) {",
        f'        throw new Error(`Invalid {param_label} "${{paramName}}": "${{raw}}"`);',
        "      }",
        "      return encodeURIComponent(raw);",
        "    },",
        "  );",
        "}",
        "",
        f"function {query_fn_name}(",
        "  url: string,",
        f"  query?: Readonly<Record<string, {query_type}>>,",
        "): string {",
        "  if (!query) {",
        "    return url;",
        "  }",
        "  const pairs: string[] = [];",
        "  for (const [k, v] of Object.entries(query)) {",
        "    if (v === undefined || v === null) continue;",
        *query_loop_lines,
        "  }",
        '  return pairs.length > 0 ? `${url}?${pairs.join("&")}` : url;',
        "}",
    )


def render_type_node_ts(
    node: TypeNode,
    *,
    fallback_type: str = "unknown",
    named_ref: Callable[[str], str] | None = None,
    object_ref: Callable[[ObjectType], str | None] | None = None,
    readonly_fields: bool = False,
    sort_fields: bool = False,
    empty_object: str | None = None,
    optional_field: Callable[[ObjectType, str], bool] | None = None,
    paren_union_in_array: bool = True,
    paren_union_str: bool = False,
    generic_override: Callable[[GenericType, Callable[[TypeNode], str]], str | None] | None = None,
    recurse_stream: bool = True,
) -> str:
    """Render a ``TypeNode`` IR tree into a TypeScript type expression."""

    def _render(cur: TypeNode) -> str:
        if isinstance(cur, AnnotatedType):
            return _render(cur.base)
        if isinstance(cur, UnknownType):
            return fallback_type
        if isinstance(cur, NamedTypeRef):
            return named_ref(cur.name) if named_ref is not None else cur.name
        if isinstance(cur, PrimitiveType):
            return cur.kind
        if isinstance(cur, LiteralType):
            return cur.to_typescript()
        if isinstance(cur, RawType):
            return cur.typescript
        if isinstance(cur, ObjectType):
            if object_ref is not None:
                ref = object_ref(cur)
                if ref is not None:
                    return ref
            if empty_object is not None and not cur.fields:
                return empty_object
            prefix = "readonly " if readonly_fields else ""
            field_names = sorted(cur.fields) if sort_fields else cur.fields
            parts = ["{"]
            for field_name in field_names:
                field_type = cur.fields[field_name]
                is_opt = (
                    optional_field(cur, field_name) if optional_field is not None else field_name in cur.optional_fields
                )
                opt_mark = "?" if is_opt else ""
                parts.append(f"{prefix}{format_ts_property_key(field_name)}{opt_mark}: {_render(field_type)};")
            parts.append("}")
            return " ".join(parts)
        if isinstance(cur, ArrayType):
            inner = _render(cur.item)
            if (paren_union_str and (" | " in inner or " & " in inner)) or (
                paren_union_in_array and isinstance(cur.item, UnionType)
            ):
                return f"({inner})[]"
            return f"{inner}[]"
        if isinstance(cur, TupleType):
            return f"[{', '.join(_render(item) for item in cur.items)}]"
        if isinstance(cur, UnionType):
            if not cur.variants:
                return fallback_type
            return " | ".join(_render(variant) for variant in cur.variants)
        if isinstance(cur, GenericType):
            if generic_override is not None:
                overridden = generic_override(cur, _render)
                if overridden is not None:
                    return overridden
            return f"{cur.name}<{', '.join(_render(param) for param in cur.params)}>"
        if isinstance(cur, StreamType):
            return f"AsyncIterable<{_render(cur.item)}>" if recurse_stream else cur.to_typescript()
        return cur.to_typescript()

    return _render(node)


def unwrap_annotated(node: TypeNode) -> TypeNode:
    """Strip outer ``AnnotatedType`` wrappers from ``node``."""
    cursor = node
    while isinstance(cursor, AnnotatedType):
        cursor = cursor.base
    return cursor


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


class BaseValidatorEmitter(SchemaEmitter):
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
            body_lines.extend(
                self._emit_declared_object(name, self._declared[name], recursive_defaults=recursive_defaults)
            )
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
                fields.append(f"{format_ts_property_key(res.external_name)}: {expr}")
            body_lines.append(f"export const {safe_id}Params = {self._prefix}.object({{{', '.join(fields)}}});")
            body_lines.append(f"export const {safe_id}Response = {self._node_to_expr(route.return_type, ())};")
            if route.receive_schema is not None and not isinstance(route.receive_schema, UnknownType):
                body_lines.append(f"export const {safe_id}Receive = {self._node_to_expr(route.receive_schema, ())};")
            if route.send_schema is not None and not isinstance(route.send_schema, UnknownType):
                body_lines.append(f"export const {safe_id}Send = {self._node_to_expr(route.send_schema, ())};")
            body_lines.append("")

        return self._assemble_module(body_lines)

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
        root_schema_name = (node.name or target_name) if isinstance(node, ObjectType) else None
        if isinstance(node, ObjectType) and root_schema_name is not None:
            self._declared[root_schema_name] = node
        self._recursive_names, self._recursive_edges = self._recursive_info()
        recursive_defaults = self._recursive_has_defaults()

        body_lines: list[str] = []
        for declared_name in self._dependency_order():
            if root_schema_name is not None and declared_name == root_schema_name:
                continue
            body_lines.extend(
                self._emit_declared_object(
                    declared_name, self._declared[declared_name], recursive_defaults=recursive_defaults
                )
            )
            body_lines.append("")

        if isinstance(node, ObjectType) and root_schema_name is not None:
            body_lines.extend(self._emit_declared_object(root_schema_name, node, recursive_defaults=recursive_defaults))
        else:
            body_lines.append(f"export const {target_name}Schema = {self._node_to_expr(node)};")
            body_lines.append(self._emit_type_alias(target_name))

        return self._assemble_module(body_lines)

    def _emit_declared_object(
        self,
        name: str,
        obj: ObjectType,
        *,
        recursive_defaults: Mapping[str, bool],
    ) -> list[str]:
        """Emit structural aliases (when recursive), object declaration, and type alias for one model."""
        lines: list[str] = []
        is_recursive = name in self._recursive_names
        has_defaults = recursive_defaults.get(name, False)
        if is_recursive:
            lines.extend(
                self._emit_structural_aliases(name, obj, with_input=has_defaults, recursive_defaults=recursive_defaults)
            )
            lines.append("")
        self._current_decl = name
        try:
            lines.extend(self._emit_object_decl(name, obj, recursive=is_recursive, has_defaults=has_defaults))
        finally:
            self._current_decl = None
        if not is_recursive:
            lines.append(self._emit_type_alias(name))
        return lines

    def _assemble_module(self, body_lines: list[str]) -> str:
        """Join generated module header, optional unique-items helper, and body lines."""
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

    def _structural_named_ref(
        self,
        name: str,
        *,
        input_mode: bool,
        recursive_defaults: Mapping[str, bool],
    ) -> str:
        if input_mode and name in self._declared and recursive_defaults.get(name, False):
            return f"{name}Input" if name in self._recursive_names else self._emit_input_type_ref(name)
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
        modes: tuple[tuple[str, bool], ...] = (
            ((f"{name}Input", True), (name, False)) if with_input else ((name, False),)
        )
        for alias_name, input_mode in modes:
            rendered_fields: list[str] = []
            for field_name, field_type in obj.fields.items():
                is_optional = (
                    field_name in obj.optional_fields or field_name in obj.defaults
                    if input_mode
                    else field_name in obj.optional_fields and field_name not in obj.defaults
                )
                opt_mark = "?" if is_optional else ""
                field_ts = self._structural_ts(field_type, input_mode=input_mode, recursive_defaults=recursive_defaults)
                rendered_fields.append(f"  {format_ts_property_key(field_name)}{opt_mark}: {field_ts};")
            if rendered_fields:
                lines.append(f"export type {alias_name} = {{\n" + "\n".join(rendered_fields) + "\n};")
            else:
                lines.append(f"export type {alias_name} = Record<string, never>;")
        return lines

    def _structural_ts(
        self,
        node: TypeNode,
        *,
        input_mode: bool,
        recursive_defaults: Mapping[str, bool],
    ) -> str:
        """Render a TypeScript type expression for a structural alias, mapping recursive refs appropriately."""

        def _named(name: str) -> str:
            return self._structural_named_ref(name, input_mode=input_mode, recursive_defaults=recursive_defaults)

        def _obj_ref(cur: ObjectType) -> str | None:
            return _named(cur.name) if cur.name and cur.name in self._declared else None

        def _is_opt(cur: ObjectType, field_name: str) -> bool:
            if input_mode:
                return field_name in cur.optional_fields or field_name in cur.defaults
            return field_name in cur.optional_fields and field_name not in cur.defaults

        def _generic(cur: GenericType, render: Callable[[TypeNode], str]) -> str:
            if cur.name in {"Set", "ReadonlySet"} and cur.params:
                return f"Set<{render(cur.params[0])}>"
            if cur.name == "Record" and len(cur.params) == 2:
                return f"Record<{render(cur.params[0])}, {render(cur.params[1])}>"
            return cur.to_typescript()

        return render_type_node_ts(
            node,
            named_ref=_named,
            object_ref=_obj_ref,
            optional_field=_is_opt,
            generic_override=_generic,
            recurse_stream=False,
        )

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
            fields.append(f"{format_ts_property_key(field_name)}: {expr}")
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
            if ref_name is None:
                msg = f"Type reference node {node!r} is missing a name"
                raise RuntimeError(msg)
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


def _validate_primitive_default(value: object, node: PrimitiveType) -> None:
    if node.kind == "null":
        if value is not None:
            raise ValueError(f"Invalid default {value!r} for null type")
        return
    if node.kind == "boolean":
        if not isinstance(value, bool):
            raise ValueError(f"Invalid default {value!r} for boolean type")
        return
    if node.kind == "number":
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
            raise ValueError(f"Invalid default {value!r} for number type")
        if node.format == "integer" and not isinstance(value, int):
            raise ValueError(f"Invalid default {value!r} for integer type")
        return
    if node.kind == "string":
        if not isinstance(value, str):
            raise ValueError(f"Invalid default {value!r} for string type")
        if node.format == "decimal" and not DECIMAL_RE.fullmatch(value):
            raise ValueError(f"Invalid decimal default {value!r}")


def _validate_object_default(
    value: object,
    node: ObjectType,
    declared: dict[str, ObjectType],
    *,
    seen_refs: frozenset[str],
) -> None:
    if not isinstance(value, dict):
        raise ValueError(f"Invalid default {value!r} for object type")
    if node.closed:
        extra = set(value) - set(node.fields)
        if extra:
            raise ValueError(f"Invalid default {value!r}: unexpected keys {sorted(extra)!r} for closed object")
    for field_name, field_node in node.fields.items():
        if field_name in value:
            _validate_default_value(value[field_name], field_node, declared, _seen_refs=seen_refs)
        elif field_name not in node.optional_fields and field_name not in node.defaults:
            raise ValueError(f"Invalid default {value!r}: missing required field {field_name!r}")


def _validate_union_default(
    value: object,
    node: UnionType,
    declared: dict[str, ObjectType],
    *,
    seen_refs: frozenset[str],
) -> None:
    for variant in node.variants:
        try:
            _validate_default_value(value, variant, declared, _seen_refs=seen_refs)
        except ValueError:
            continue
        return
    raise ValueError(f"Invalid default {value!r} for union type")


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
        _validate_primitive_default(value, node)
        return
    if isinstance(node, LiteralType):
        if value != node.value or type(value) is not type(node.value):
            raise ValueError(f"Invalid default {value!r} for literal {node.value!r}")
        return
    if isinstance(node, UnionType):
        _validate_union_default(value, node, declared, seen_refs=_seen_refs)
        return
    if isinstance(node, ArrayType):
        if not isinstance(value, list):
            raise ValueError(f"Invalid default {value!r} for array type")
        for item in value:
            _validate_default_value(item, node.item, declared, _seen_refs=_seen_refs)
        return
    if isinstance(node, TupleType):
        if not isinstance(value, (list, tuple)) or len(value) != len(node.items):
            raise ValueError(f"Invalid default {value!r} for tuple type")
        for item, item_node in zip(value, node.items, strict=True):
            _validate_default_value(item, item_node, declared, _seen_refs=_seen_refs)
        return
    if isinstance(node, ObjectType):
        _validate_object_default(value, node, declared, seen_refs=_seen_refs)
        return
    if isinstance(node, GenericType) and node.name == "Record" and len(node.params) == 2:
        if not isinstance(value, dict):
            raise ValueError(f"Invalid default {value!r} for Record type")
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
