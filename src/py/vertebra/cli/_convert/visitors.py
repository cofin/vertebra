"""Inspect annotations and scoped references and apply source edits."""

import ast
import difflib
from collections.abc import Sequence

from vertebra.cli._convert.models import _SourceIndex, _TextEdit
from vertebra.cli._convert.rules import _DICT_ATTRS, _NON_BODY_MARKER_NAMES, _NON_BODY_TYPE_NAMES

__all__ = (
    "_ReferenceRenameVisitor",
    "_StateAttributeVisitor",
    "_annotation_mentions_any",
    "_annotation_skips_request_body",
    "_apply_edits",
    "_build_diff",
    "_collect_args_with_defaults",
    "_decorator_has_kwarg",
    "_find_import_insertion_offset",
    "_format_import_from",
    "_is_explicit_param_or_di_call",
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
