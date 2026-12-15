"""Inspect annotations and scoped references and apply source edits."""

import ast
import difflib
from collections.abc import Sequence

from vertebra.cli._convert.models import _DTOConfigSpec, _ModelFieldInfo, _SourceIndex, _TextEdit
from vertebra.cli._convert.rules import _DICT_ATTRS, _NON_BODY_MARKER_NAMES, _NON_BODY_TYPE_NAMES

__all__ = (
    "_ReferenceRenameVisitor",
    "_StateAttributeVisitor",
    "_annotation_mentions_any",
    "_annotation_skips_request_body",
    "_apply_edits",
    "_build_diff",
    "_build_parent_map",
    "_collect_args_with_defaults",
    "_decorator_has_kwarg",
    "_extract_class_fields",
    "_extract_dto_config",
    "_extract_simple_name",
    "_find_enclosing_stmt",
    "_find_helpers_insertion_offset",
    "_find_import_insertion_offset",
    "_format_import_from",
    "_format_struct_field",
    "_is_explicit_param_or_di_call",
    "_rewrite_call_kwarg_edits",
    "_route_decorator_accepts_body",
    "_string_annotation_skips_request_body",
)


class _StateAttributeVisitor(ast.NodeVisitor):
    """Find non-dict attribute accesses on ``State``-annotated parameters within a function body."""

    __slots__ = ("_state_params", "hits")

    def __init__(self, state_params: set[str]) -> None:
        self._state_params = state_params
        self.hits: list[tuple[ast.Attribute, str, str]] = []

    def visit_Attribute(self, node: ast.Attribute) -> None:
        if isinstance(node.value, ast.Name) and node.value.id in self._state_params and node.attr not in _DICT_ATTRS:
            self.hits.append((node, node.value.id, node.attr))
        self.generic_visit(node)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._visit_nested_callable(node)

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._visit_nested_callable(node)

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        return

    def _visit_nested_callable(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        shadowed = {arg.arg for arg, _ in _collect_args_with_defaults(node.args)}
        remaining = self._state_params - shadowed
        if not remaining:
            return
        nested = _StateAttributeVisitor(remaining)
        for stmt in node.body:
            nested.visit(stmt)
        self.hits.extend(nested.hits)


class _ReferenceRenameVisitor(ast.NodeVisitor):
    """Collect non-shadowed symbol reference edits while respecting local bindings."""

    __slots__ = ("_handled_nodes", "_rename_map", "_shadowed", "name_edits", "string_annotation_edits")

    def __init__(self, rename_map: dict[str, str], handled_nodes: set[int]) -> None:
        self._rename_map = rename_map
        self._handled_nodes = handled_nodes
        self._shadowed: list[set[str]] = []
        self.name_edits: list[tuple[ast.Name, str]] = []
        self.string_annotation_edits: list[tuple[ast.Constant, str]] = []

    def visit_Name(self, node: ast.Name) -> None:
        if id(node) in self._handled_nodes:
            return
        if isinstance(node.ctx, ast.Load) and not self._is_shadowed(node.id):
            replacement = self._rename_map.get(node.id)
            if replacement is not None:
                self.name_edits.append((node, replacement))

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._visit_callable(node)

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._visit_callable(node)

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        for dec in node.decorator_list:
            self.visit(dec)
        for base in node.bases:
            self.visit(base)
        for kw in node.keywords:
            self.visit(kw)
        self._shadowed.append({node.name})
        for stmt in node.body:
            self.visit(stmt)
        self._shadowed.pop()

    def _is_shadowed(self, name: str) -> bool:
        return any(name in scope for scope in self._shadowed)

    def _visit_callable(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        for dec in node.decorator_list:
            self.visit(dec)
        self._visit_arguments(node.args)
        if node.returns is not None:
            self._visit_annotation(node.returns)

        local_names = {arg.arg for arg, _ in _collect_args_with_defaults(node.args)}
        if node.args.vararg is not None:
            local_names.add(node.args.vararg.arg)
        if node.args.kwarg is not None:
            local_names.add(node.args.kwarg.arg)
        self._shadowed.append(local_names)
        for stmt in node.body:
            self.visit(stmt)
        self._shadowed.pop()

    def _visit_arguments(self, args: ast.arguments) -> None:
        for arg, default_node in _collect_args_with_defaults(args):
            if arg.annotation is not None:
                self._visit_annotation(arg.annotation)
            if default_node is not None:
                self.visit(default_node)
        if args.vararg is not None and args.vararg.annotation is not None:
            self._visit_annotation(args.vararg.annotation)
        if args.kwarg is not None and args.kwarg.annotation is not None:
            self._visit_annotation(args.kwarg.annotation)

    def _visit_annotation(self, expr: ast.expr) -> None:
        if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
            stripped = expr.value.strip()
            replacement = self._rename_map.get(stripped)
            if replacement is not None and not self._is_shadowed(stripped):
                self.string_annotation_edits.append((expr, replacement))
            return
        self.visit(expr)


def _collect_args_with_defaults(args: ast.arguments) -> list[tuple[ast.arg, ast.expr | None]]:
    positional = list(args.posonlyargs) + list(args.args)
    default_offset = len(positional) - len(args.defaults)
    pairs: list[tuple[ast.arg, ast.expr | None]] = []
    for idx, arg in enumerate(positional):
        default_node = args.defaults[idx - default_offset] if idx >= default_offset else None
        pairs.append((arg, default_node))
    for arg, kw_default in zip(args.kwonlyargs, args.kw_defaults, strict=True):
        pairs.append((arg, kw_default))
    return pairs


def _decorator_has_kwarg(dec: ast.expr, kw_name: str) -> bool:
    if not isinstance(dec, ast.Call):
        return False
    return any(kw.arg == kw_name for kw in dec.keywords)


def _route_decorator_accepts_body(dec: ast.expr) -> bool:
    if not isinstance(dec, ast.Call):
        return False
    for kw in dec.keywords:
        if kw.arg != "http_method":
            continue
        if isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
            return kw.value.value.upper() in ("POST", "PUT", "PATCH")
        if isinstance(kw.value, (ast.List, ast.Tuple, ast.Set)):
            for elt in kw.value.elts:
                if (
                    isinstance(elt, ast.Constant)
                    and isinstance(elt.value, str)
                    and elt.value.upper()
                    in (
                        "POST",
                        "PUT",
                        "PATCH",
                    )
                ):
                    return True
    return False


def _is_explicit_param_or_di_call(expr: ast.expr) -> bool:
    if isinstance(expr, ast.Call):
        callee_name = _extract_simple_name(expr.func)
        return callee_name in _NON_BODY_MARKER_NAMES
    return False


def _extract_simple_name(expr: ast.expr) -> str | None:
    if isinstance(expr, ast.Name):
        return expr.id
    if isinstance(expr, ast.Attribute):
        return expr.attr
    return None


def _annotation_skips_request_body(annotation: ast.expr) -> bool:
    if isinstance(annotation, ast.Name):
        return annotation.id in _NON_BODY_TYPE_NAMES

    if isinstance(annotation, ast.Attribute):
        return annotation.attr in _NON_BODY_TYPE_NAMES

    if isinstance(annotation, ast.BinOp) and isinstance(annotation.op, ast.BitOr):
        return _annotation_skips_request_body(annotation.left) or _annotation_skips_request_body(annotation.right)

    if isinstance(annotation, ast.Subscript):
        outer = _extract_simple_name(annotation.value)
        if outer in _NON_BODY_TYPE_NAMES:
            return True
        if outer == "Annotated" and isinstance(annotation.slice, ast.Tuple) and annotation.slice.elts:
            base = annotation.slice.elts[0]
            if _annotation_skips_request_body(base):
                return True
            for meta in annotation.slice.elts[1:]:
                if _is_explicit_param_or_di_call(meta):
                    return True
                meta_name = _extract_simple_name(meta)
                if meta_name in _NON_BODY_MARKER_NAMES or meta_name in _NON_BODY_TYPE_NAMES:
                    return True
        if outer in ("Optional", "Union"):
            elts = annotation.slice.elts if isinstance(annotation.slice, ast.Tuple) else [annotation.slice]
            return any(_annotation_skips_request_body(elt) for elt in elts)

    return False


def _string_annotation_skips_request_body(inner: str) -> bool:
    try:
        parsed = ast.parse(inner, mode="eval")
    except SyntaxError:
        return any(inner.startswith(prefix) for prefix in _NON_BODY_TYPE_NAMES)
    return _annotation_skips_request_body(parsed.body)


def _annotation_mentions_any(annotation: ast.expr, target_names: set[str]) -> bool:
    if isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
        try:
            parsed = ast.parse(annotation.value, mode="eval")
        except SyntaxError:
            return annotation.value.strip() in target_names
        return _annotation_mentions_any(parsed.body, target_names)
    return any(isinstance(node, ast.Name) and node.id in target_names for node in ast.walk(annotation))


def _format_import_from(
    module: str,
    aliases: Sequence[tuple[str, str | None]],
    indent: str,
    *,
    include_first_indent: bool = True,
) -> str:
    unique = sorted(set(aliases), key=lambda item: (item[0], item[1] or ""))
    rendered = [f"{name} as {asname}" if asname else name for name, asname in unique]
    first_prefix = indent if include_first_indent else ""
    single_line = f"{first_prefix}from {module} import {', '.join(rendered)}"
    if len(indent) + len(single_line.lstrip(" \t")) <= 120:
        return single_line
    body = "".join(f"{indent}    {item},\n" for item in rendered)
    return f"{first_prefix}from {module} import (\n{body}{indent})"


def _find_import_insertion_offset(tree: ast.Module, index: _SourceIndex) -> int:
    insert_after_line = 0
    for idx, stmt in enumerate(tree.body):
        if (
            idx == 0
            and isinstance(stmt, ast.Expr)
            and isinstance(stmt.value, ast.Constant)
            and isinstance(stmt.value.value, str)
        ):
            insert_after_line = stmt.end_lineno or stmt.lineno
            continue
        if isinstance(stmt, ast.ImportFrom) and stmt.module == "__future__":
            insert_after_line = stmt.end_lineno or stmt.lineno
            continue
        break
    if insert_after_line == 0:
        return 0
    return index.line_end_offset(insert_after_line)


def _apply_edits(source: str, edits: Sequence[_TextEdit]) -> tuple[str, int]:
    """Splice source once, inserting before replacements and preferring outer spans."""
    if not edits:
        return source, 0

    ordered = sorted(dict.fromkeys(edits), key=lambda edit: (edit.start, edit.start != edit.end, -edit.end))
    pieces: list[str] = []
    cursor = 0
    applied = 0
    for edit in ordered:
        if edit.start < cursor:
            continue
        pieces.append(source[cursor : edit.start])
        pieces.append(edit.replacement)
        if source[edit.start : edit.end] != edit.replacement:
            applied += 1
        cursor = edit.end
    pieces.append(source[cursor:])
    return "".join(pieces), applied


def _build_diff(original: str, updated: str, path: str) -> str:
    return "".join(
        difflib.unified_diff(
            original.splitlines(keepends=True),
            updated.splitlines(keepends=True),
            fromfile=f"a/{path}",
            tofile=f"b/{path}",
        )
    )


def _build_parent_map(tree: ast.AST) -> dict[int, ast.AST]:
    """Build a mapping from ``id(child)`` to parent AST node across ``tree``."""
    parents: dict[int, ast.AST] = {}
    for parent in ast.walk(tree):
        for child in ast.iter_child_nodes(parent):
            parents[id(child)] = parent
    return parents


def _find_enclosing_stmt(node: ast.AST, parent_map: dict[int, ast.AST]) -> ast.stmt | None:
    """Return the nearest enclosing ``ast.stmt`` for ``node``."""
    cur: ast.AST | None = node
    while cur is not None:
        if isinstance(cur, ast.stmt):
            return cur
        cur = parent_map.get(id(cur))
    return None


def _find_helpers_insertion_offset(tree: ast.Module, index: _SourceIndex) -> int:
    """Return the character offset after leading docstrings and top-level imports."""
    insert_after_line = 0
    for idx, stmt in enumerate(tree.body):
        if (
            idx == 0
            and isinstance(stmt, ast.Expr)
            and isinstance(stmt.value, ast.Constant)
            and isinstance(stmt.value.value, str)
        ):
            insert_after_line = stmt.end_lineno or stmt.lineno
            continue
        if isinstance(stmt, (ast.Import, ast.ImportFrom)):
            insert_after_line = stmt.end_lineno or stmt.lineno
            continue
        break
    if insert_after_line == 0:
        return 0
    return index.line_end_offset(insert_after_line)


def _is_class_var_annotation(annotation: ast.expr) -> bool:
    if isinstance(annotation, ast.Subscript):
        return _extract_simple_name(annotation.value) == "ClassVar"
    return _extract_simple_name(annotation) == "ClassVar"


def _extract_dto_field_mark(annotation: ast.expr) -> tuple[str, str | None]:
    """Strip ``dto_field(...)`` / ``Mark.*`` metadata from ``Annotated[...]`` when present."""
    if not (
        isinstance(annotation, ast.Subscript)
        and _extract_simple_name(annotation.value) == "Annotated"
        and isinstance(annotation.slice, ast.Tuple)
        and len(annotation.slice.elts) >= 2
    ):
        return "", None
    mark: str | None = None
    for meta in annotation.slice.elts[1:]:
        if isinstance(meta, ast.Call) and _extract_simple_name(meta.func) == "dto_field":
            if meta.args and isinstance(meta.args[0], ast.Constant) and isinstance(meta.args[0].value, str):
                mark = meta.args[0].value
            for kw in meta.keywords:
                if kw.arg == "mark" and isinstance(kw.value, ast.Attribute):
                    mark = kw.value.attr.lower().replace("_", "-")
                elif kw.arg == "mark" and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
                    mark = kw.value.value
        elif isinstance(meta, ast.Attribute) and isinstance(meta.value, ast.Name) and meta.value.id == "Mark":
            mark = meta.attr.lower().replace("_", "-")
    return "", mark


def _extract_class_fields(cls_node: ast.ClassDef, index: _SourceIndex) -> tuple[_ModelFieldInfo, ...]:
    """Extract annotated instance fields from a model ``ClassDef``."""
    fields: list[_ModelFieldInfo] = []
    for stmt in cls_node.body:
        if not isinstance(stmt, ast.AnnAssign) or not isinstance(stmt.target, ast.Name):
            continue
        if _is_class_var_annotation(stmt.annotation):
            continue
        name = stmt.target.id
        ann_text = index.slice_node(stmt.annotation)
        _, mark = _extract_dto_field_mark(stmt.annotation)
        if (
            mark is not None
            and isinstance(stmt.annotation, ast.Subscript)
            and isinstance(stmt.annotation.slice, ast.Tuple)
            and stmt.annotation.slice.elts
        ):
            ann_text = index.slice_node(stmt.annotation.slice.elts[0])
        default_text = index.slice_node(stmt.value) if stmt.value is not None else None
        is_dc_field = isinstance(stmt.value, ast.Call) and _extract_simple_name(stmt.value.func) == "field"
        is_ms_field = (
            isinstance(stmt.value, ast.Call)
            and isinstance(stmt.value.func, ast.Attribute)
            and _extract_simple_name(stmt.value.func.value) == "msgspec"
            and stmt.value.func.attr == "field"
        )
        fields.append(
            _ModelFieldInfo(
                name=name,
                annotation=ann_text,
                default=default_text,
                is_dataclass_field_call=is_dc_field,
                is_msgspec_field_call=is_ms_field,
                mark=mark,
            )
        )
    return tuple(fields)


def _extract_string_collection(expr: ast.expr) -> tuple[tuple[str, ...], bool]:
    if not isinstance(expr, (ast.Set, ast.List, ast.Tuple)):
        return (), True
    items: list[str] = []
    for elt in expr.elts:
        if isinstance(elt, ast.Constant) and isinstance(elt.value, str):
            items.append(elt.value)
        else:
            return (), True
    return tuple(items), False


def _extract_dto_config(call: ast.Call, index: _SourceIndex) -> _DTOConfigSpec:
    """Extract static configuration options from a ``DTOConfig(...)`` call."""
    del index
    exclude: tuple[str, ...] = ()
    include: tuple[str, ...] = ()
    rename_fields: tuple[tuple[str, str], ...] = ()
    rename_strategy: str | None = None
    partial = False
    forbid_unknown = False
    dynamic = bool(call.args)

    for kw in call.keywords:
        if kw.arg == "exclude":
            exclude, is_dyn = _extract_string_collection(kw.value)
            dynamic = dynamic or is_dyn
        elif kw.arg == "include":
            include, is_dyn = _extract_string_collection(kw.value)
            dynamic = dynamic or is_dyn
        elif kw.arg == "rename_fields":
            if isinstance(kw.value, ast.Dict):
                pairs: list[tuple[str, str]] = []
                for key_node, val_node in zip(kw.value.keys, kw.value.values, strict=True):
                    if (
                        isinstance(key_node, ast.Constant)
                        and isinstance(key_node.value, str)
                        and isinstance(val_node, ast.Constant)
                        and isinstance(val_node.value, str)
                    ):
                        pairs.append((key_node.value, val_node.value))
                    else:
                        dynamic = True
                        break
                rename_fields = tuple(pairs)
            else:
                dynamic = True
        elif kw.arg == "rename_strategy":
            if isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
                rename_strategy = kw.value.value
            elif isinstance(kw.value, ast.Attribute):
                rename_strategy = kw.value.attr.lower()
            else:
                dynamic = True
        elif kw.arg == "partial":
            if isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, bool):
                partial = kw.value.value
            else:
                dynamic = True
        elif kw.arg == "forbid_unknown_fields":
            if isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, bool):
                forbid_unknown = kw.value.value
            else:
                dynamic = True

    return _DTOConfigSpec(
        exclude=exclude,
        include=include,
        rename_fields=rename_fields,
        rename_strategy=rename_strategy,
        partial=partial,
        forbid_unknown_fields=forbid_unknown,
        dynamic=dynamic,
    )


def _format_struct_field(
    field: _ModelFieldInfo,
    *,
    rename_to: str | None = None,
    partial: bool = False,
) -> str:
    """Format a projected ``msgspec.Struct`` field declaration."""
    annotation = field.annotation
    if partial and "None" not in annotation:
        annotation = f"{annotation} | None"

    default_expr = field.default
    if default_expr is not None and field.is_dataclass_field_call:
        try:
            parsed = ast.parse(default_expr, mode="eval").body
        except SyntaxError:
            parsed = None
        if isinstance(parsed, ast.Call):
            kw_parts = [
                f"{kw.arg}={ast.unparse(kw.value)}"
                for kw in parsed.keywords
                if kw.arg in ("default", "default_factory")
            ]
            if rename_to is not None:
                kw_parts.append(f"name={rename_to!r}")
            return f"{field.name}: {annotation} = msgspec.field({', '.join(kw_parts)})"

    if default_expr is not None and field.is_msgspec_field_call and rename_to is not None:
        inner = default_expr[default_expr.find("(") + 1 : default_expr.rfind(")")].strip()
        parts = [inner, f"name={rename_to!r}"] if inner else [f"name={rename_to!r}"]
        return f"{field.name}: {annotation} = msgspec.field({', '.join(parts)})"

    if partial and default_expr is None:
        default_expr = "None"

    if rename_to is not None:
        if default_expr is not None:
            return f"{field.name}: {annotation} = msgspec.field(default={default_expr}, name={rename_to!r})"
        return f"{field.name}: {annotation} = msgspec.field(name={rename_to!r})"

    if default_expr is not None:
        return f"{field.name}: {annotation} = {default_expr}"
    return f"{field.name}: {annotation}"


def _append_sequence_items_edit(
    seq_node: ast.List | ast.Tuple,
    items: Sequence[str],
    index: _SourceIndex,
    *,
    is_tuple: bool,
) -> _TextEdit:
    seq_start, seq_end = index.span(seq_node)
    close_pos = seq_end - 1
    if not seq_node.elts:
        body = ", ".join(items)
        if is_tuple and len(items) == 1:
            body = f"{body},"
        return _TextEdit(start=seq_start + 1, end=close_pos, replacement=body)

    last_elt = seq_node.elts[-1]
    last_end = index.span(last_elt)[1]
    tail = index.source[last_end:close_pos]
    if "\n" in tail:
        elem_indent = index.line_indent(last_elt.lineno)
        close_indent = index.line_indent(seq_node.end_lineno or seq_node.lineno)
        joined = "".join(f",\n{elem_indent}{item}" for item in items)
        return _TextEdit(start=last_end, end=close_pos, replacement=f"{joined},\n{close_indent}")
    return _TextEdit(start=last_end, end=close_pos, replacement=f", {', '.join(items)}")


def _append_dict_entries_edit(
    dict_node: ast.Dict,
    entries: Sequence[str],
    index: _SourceIndex,
) -> _TextEdit:
    dict_start, dict_end = index.span(dict_node)
    close_pos = dict_end - 1
    if not dict_node.values:
        return _TextEdit(start=dict_start + 1, end=close_pos, replacement=", ".join(entries))

    last_val = dict_node.values[-1]
    last_end = index.span(last_val)[1]
    tail = index.source[last_end:close_pos]
    if "\n" in tail:
        elem_indent = index.line_indent(last_val.lineno)
        close_indent = index.line_indent(dict_node.end_lineno or dict_node.lineno)
        joined = "".join(f",\n{elem_indent}{entry}" for entry in entries)
        return _TextEdit(start=last_end, end=close_pos, replacement=f"{joined},\n{close_indent}")
    return _TextEdit(start=last_end, end=close_pos, replacement=f", {', '.join(entries)}")


def _rewrite_call_kwarg_edits(
    call: ast.Call,
    index: _SourceIndex,
    *,
    remove_kws: set[str],
    replace_kws: dict[str, str],
    append_list_kws: dict[str, list[str]],
    append_dict_kws: dict[str, list[str]],
) -> list[_TextEdit]:
    """Compute non-overlapping edits for removing, replacing, and merging call kwargs."""
    edits: list[_TextEdit] = []
    local_replace = dict(replace_kws)
    present_kws: dict[str, ast.keyword] = {kw.arg: kw for kw in call.keywords if kw.arg is not None}
    extra_tail_kwargs: list[str] = []

    removable_slots = [
        kw.arg for kw in call.keywords if kw.arg is not None and kw.arg in remove_kws and kw.arg not in local_replace
    ]

    for kw_name, items in append_list_kws.items():
        if not items:
            continue
        existing = present_kws.get(kw_name)
        if existing is not None:
            if isinstance(existing.value, ast.List):
                edits.append(_append_sequence_items_edit(existing.value, items, index, is_tuple=False))
            elif isinstance(existing.value, ast.Tuple):
                edits.append(_append_sequence_items_edit(existing.value, items, index, is_tuple=True))
            else:
                v_start, v_end = index.span(existing.value)
                orig = index.slice_node(existing.value)
                edits.append(_TextEdit(start=v_start, end=v_end, replacement=f"[*{orig}, {', '.join(items)}]"))
        else:
            rendered = f"{kw_name}=[{', '.join(items)}]"
            if removable_slots:
                slot = removable_slots.pop(0)
                local_replace[slot] = rendered
            else:
                extra_tail_kwargs.append(rendered)

    for kw_name, entries in append_dict_kws.items():
        if not entries:
            continue
        existing = present_kws.get(kw_name)
        if existing is not None:
            if isinstance(existing.value, ast.Dict):
                edits.append(_append_dict_entries_edit(existing.value, entries, index))
            else:
                v_start, v_end = index.span(existing.value)
                orig = index.slice_node(existing.value)
                edits.append(_TextEdit(start=v_start, end=v_end, replacement=f"{{**{orig}, {', '.join(entries)}}}"))
        else:
            rendered = f"{kw_name}={{{', '.join(entries)}}}"
            if removable_slots:
                slot = removable_slots.pop(0)
                local_replace[slot] = rendered
            else:
                extra_tail_kwargs.append(rendered)

    all_items: list[tuple[int, int, ast.expr | ast.keyword]] = []
    for arg in call.args:
        s, e = index.span(arg)
        all_items.append((s, e, arg))
    for kw in call.keywords:
        s, e = index.span(kw)
        all_items.append((s, e, kw))
    all_items.sort(key=lambda entry: (entry[0], entry[1]))

    deleted_flags: list[bool] = []
    for s, e, item in all_items:
        if isinstance(item, ast.keyword) and item.arg is not None:
            if item.arg in local_replace:
                edits.append(_TextEdit(start=s, end=e, replacement=local_replace[item.arg]))
                deleted_flags.append(False)
            elif item.arg in remove_kws:
                deleted_flags.append(True)
            else:
                deleted_flags.append(False)
        else:
            deleted_flags.append(False)

    func_end = index.span(call.func)[1]
    lparen = index.source.find("(", func_end)
    rparen = index.span(call)[1] - 1

    if all_items and all(deleted_flags):
        if extra_tail_kwargs:
            edits.append(_TextEdit(start=lparen + 1, end=rparen, replacement=", ".join(extra_tail_kwargs)))
        else:
            edits.append(_TextEdit(start=lparen + 1, end=rparen, replacement=""))
        return edits

    tail_consumed = False
    idx = 0
    while idx < len(all_items):
        if not deleted_flags[idx]:
            idx += 1
            continue
        run_end = idx
        while run_end + 1 < len(all_items) and deleted_flags[run_end + 1]:
            run_end += 1

        if run_end + 1 < len(all_items):
            edits.append(_TextEdit(start=all_items[idx][0], end=all_items[run_end + 1][0], replacement=""))
        else:
            prev_end = all_items[idx - 1][1]
            tail_slice = index.source[prev_end:rparen]
            if "\n" in tail_slice:
                elem_indent = index.line_indent(all_items[idx - 1][2].lineno)
                close_indent = index.line_indent(call.end_lineno or call.lineno)
                if extra_tail_kwargs:
                    added = "".join(f",\n{elem_indent}{kw}" for kw in extra_tail_kwargs)
                    tail_repl = f"{added},\n{close_indent}"
                else:
                    tail_repl = f",\n{close_indent}"
            elif extra_tail_kwargs:
                tail_repl = "".join(f", {kw}" for kw in extra_tail_kwargs)
            else:
                tail_repl = ""
            edits.append(_TextEdit(start=prev_end, end=rparen, replacement=tail_repl))
            tail_consumed = True
        idx = run_end + 1

    if extra_tail_kwargs and not tail_consumed:
        if not all_items:
            edits.append(_TextEdit(start=lparen + 1, end=rparen, replacement=", ".join(extra_tail_kwargs)))
        else:
            last_end = all_items[-1][1]
            tail_slice = index.source[last_end:rparen]
            if "\n" in tail_slice:
                elem_indent = index.line_indent(all_items[-1][2].lineno)
                close_indent = index.line_indent(call.end_lineno or call.lineno)
                added = "".join(f",\n{elem_indent}{kw}" for kw in extra_tail_kwargs)
                tail_repl = f"{added},\n{close_indent}"
            else:
                tail_repl = "".join(f", {kw}" for kw in extra_tail_kwargs)
            edits.append(_TextEdit(start=last_end, end=rparen, replacement=tail_repl))

    return edits
