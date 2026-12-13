"""Rewrite Litestar source files while preserving formatting outside edited spans."""

import ast

from vertebra.cli._convert.models import (
    ConversionDiagnostic,
    DiagnosticSeverity,
    FileConversionResult,
    _DiagSpec,
    _ImportBinding,
    _SourceIndex,
    _TextEdit,
)
from vertebra.cli._convert.rules import (
    _BODY_ROUTE_DECORATOR_NAMES,
    _CONTROLLER_ATTR_DIAGNOSTICS,
    _KW_DIAGNOSTICS,
    _PARAM_LOCATION_TO_CLASS,
    _RESERVED_PARAM_SUGGESTIONS,
    _ROUTE_DECORATOR_NAMES,
    _WEBSOCKET_SYMBOLS,
    _classify_import_symbol,
    _is_tracked_source_module,
    _match_module_diagnostic,
)
from vertebra.cli._convert.visitors import (
    _annotation_mentions_any,
    _annotation_skips_request_body,
    _apply_edits,
    _build_diff,
    _collect_args_with_defaults,
    _decorator_has_kwarg,
    _find_import_insertion_offset,
    _format_import_from,
    _is_explicit_param_or_di_call,
    _ReferenceRenameVisitor,
    _route_decorator_accepts_body,
    _StateAttributeVisitor,
    _string_annotation_skips_request_body,
)

__all__ = ("convert_source",)


def convert_source(
    source: str,
    *,
    path: str = "<string>",
    include_diff: bool = False,
) -> tuple[str, FileConversionResult]:
    """Convert a single Litestar Python source string to Vertebra without reformatting untouched spans."""
    try:
        tree = ast.parse(source, filename=path, type_comments=True)
    except SyntaxError as exc:
        diag = ConversionDiagnostic(
            path=path,
            line=exc.lineno or 1,
            column=max((exc.offset or 1) - 1, 0),
            code="VTB000",
            severity="unconvertible",
            message=f"SyntaxError while parsing source: {exc.msg}",
            suggestion="Fix the Python syntax error before running the Litestar converter.",
        )
        return source, FileConversionResult(path=path, diagnostics=(diag,))

    engine = _LitestarConverter(source=source, tree=tree, path=path)
    new_source, transforms_applied, diagnostics = engine.run()

    changed = new_source != source
    if changed:
        try:
            ast.parse(new_source, filename=path, type_comments=True)
        except SyntaxError as exc:
            diag = ConversionDiagnostic(
                path=path,
                line=exc.lineno or 1,
                column=max((exc.offset or 1) - 1, 0),
                code="VTB001",
                severity="unconvertible",
                message=f"Converted source failed syntax verification: {exc.msg}",
                suggestion="Inspect the source construct near the reported line and migrate it manually.",
            )
            return source, FileConversionResult(
                path=path,
                changed=False,
                written=False,
                transforms_applied=0,
                diff="",
                diagnostics=(*diagnostics, diag),
            )

    diff = _build_diff(source, new_source, path) if include_diff and changed else ""
    result = FileConversionResult(
        path=path,
        changed=changed,
        written=False,
        transforms_applied=transforms_applied if changed else 0,
        diff=diff,
        diagnostics=tuple(diagnostics),
    )
    return new_source, result


class _LitestarConverter:
    """Two-phase AST analyzer and source-span editor for a single Litestar Python module."""

    __slots__ = (
        "_bindings",
        "_deferred_import_nodes",
        "_diag_keys",
        "_diagnostics",
        "_edits",
        "_existing_vertebra_import_node",
        "_existing_vertebra_names",
        "_handled_name_nodes",
        "_has_unconverted_parameter_call",
        "_index",
        "_litestar_module_aliases",
        "_needed_param_classes",
        "_needs_request_body",
        "_parameter_call_count",
        "_path",
        "_top_level_imports",
        "_tree",
    )

    def __init__(self, *, source: str, tree: ast.Module, path: str) -> None:
        self._index = _SourceIndex(source)
        self._tree = tree
        self._path = path
        self._diagnostics: list[ConversionDiagnostic] = []
        self._diag_keys: set[tuple[int, int, str, str]] = set()
        self._edits: list[_TextEdit] = []

        self._bindings: dict[str, _ImportBinding] = {}
        self._litestar_module_aliases: dict[str, str] = {}
        self._top_level_imports: set[int] = {id(node) for node in tree.body if isinstance(node, ast.ImportFrom)}
        self._existing_vertebra_names: set[str] = set()
        self._existing_vertebra_import_node: ast.ImportFrom | None = None

        self._needed_param_classes: set[str] = set()
        self._has_unconverted_parameter_call: bool = False
        self._parameter_call_count: int = 0
        self._needs_request_body: bool = False

        self._handled_name_nodes: set[int] = set()
        self._deferred_import_nodes: list[ast.ImportFrom] = []

    def run(self) -> tuple[str, int, list[ConversionDiagnostic]]:
        """Analyze the module, generate non-overlapping span edits, and apply them bottom-to-top."""
        self._phase_collect_imports()
        self._phase_analyze_calls_and_handlers()
        self._phase_rename_references()
        self._phase_build_import_edits()

        new_source, applied = _apply_edits(self._index.source, self._edits)
        sorted_diags = sorted(
            self._diagnostics,
            key=lambda diag: (diag.line, diag.column, diag.code, diag.message),
        )
        return new_source, applied, sorted_diags

    def _emit_diag(
        self,
        node: ast.AST,
        *,
        code: str,
        severity: DiagnosticSeverity,
        message: str,
        suggestion: str | None = None,
    ) -> None:
        line = int(getattr(node, "lineno", 1) or 1)
        col = int(getattr(node, "col_offset", 0) or 0)
        key = (line, col, code, message)
        if key in self._diag_keys:
            return
        self._diag_keys.add(key)
        self._diagnostics.append(
            ConversionDiagnostic(
                path=self._path,
                line=line,
                column=col,
                code=code,
                severity=severity,
                message=message,
                suggestion=suggestion,
            )
        )

    def _emit_spec(self, node: ast.AST, spec: _DiagSpec) -> None:
        self._emit_diag(
            node,
            code=spec.code,
            severity=spec.severity,
            message=spec.message,
            suggestion=spec.suggestion,
        )

    def _phase_collect_imports(self) -> None:
        for node in ast.walk(self._tree):
            if isinstance(node, ast.Import):
                self._inspect_plain_import(node)
            elif isinstance(node, ast.ImportFrom):
                self._inspect_import_from(node)

    def _inspect_plain_import(self, node: ast.Import) -> None:
        for alias in node.names:
            mod = alias.name
            local = alias.asname or mod.split(".")[0]
            if mod == "litestar" or mod.startswith("litestar."):
                self._litestar_module_aliases[local] = mod
                spec = _match_module_diagnostic(mod)
                if spec is not None:
                    self._emit_spec(node, spec)

    def _inspect_import_from(self, node: ast.ImportFrom) -> None:
        if node.level != 0 or not node.module:
            return
        module = node.module

        if module == "vertebra":
            for alias in node.names:
                self._existing_vertebra_names.add(alias.asname or alias.name)
            if id(node) in self._top_level_imports and self._existing_vertebra_import_node is None:
                self._existing_vertebra_import_node = node
            return

        if module == "vertebra.framework.params":
            for alias in node.names:
                self._existing_vertebra_names.add(alias.asname or alias.name)
            return

        if not _is_tracked_source_module(module):
            return

        self._deferred_import_nodes.append(node)
        for alias in node.names:
            if alias.name == "*":
                continue
            local_name = alias.asname or alias.name
            rule, _ = _classify_import_symbol(module, alias.name)
            self._bindings[local_name] = _ImportBinding(
                local_name=local_name,
                source_module=module,
                original_name=alias.name,
                aliased=alias.asname is not None,
                target_module=rule.module if rule is not None else None,
                target_name=rule.target_name if rule is not None else None,
            )

    def _phase_analyze_calls_and_handlers(self) -> None:
        for node in ast.walk(self._tree):
            if isinstance(node, ast.Call):
                self._inspect_call(node)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                self._inspect_function(node)
            elif isinstance(node, ast.ClassDef):
                self._inspect_class(node)

    def _inspect_call(self, node: ast.Call) -> None:
        binding = self._resolve_call_binding(node.func)
        if binding is None:
            attr_info = self._resolve_module_attr_call(node.func)
            if attr_info is not None:
                self._inspect_module_attr_call(node, attr_info[0], attr_info[1])
            return

        if binding.source_module in ("litestar.di", "litestar") and binding.original_name == "Provide":
            self._rewrite_provide_call(node, binding)
            return

        if binding.source_module in ("litestar.params", "litestar") and binding.original_name == "Parameter":
            self._rewrite_parameter_call(node)
            return

        if binding.original_name in ("Litestar", "Router") or binding.original_name in _ROUTE_DECORATOR_NAMES:
            self._inspect_litestar_call_kwargs(node)

    def _inspect_module_attr_call(self, node: ast.Call, module: str, attr: str) -> None:
        if attr in ("Litestar", "Router") or attr in _ROUTE_DECORATOR_NAMES:
            self._inspect_litestar_call_kwargs(node)
        if module == "litestar" and attr in _WEBSOCKET_SYMBOLS:
            self._emit_diag(
                node,
                code="VTB306",
                severity="unconvertible",
                message=f"Litestar WebSocket decorator/handler `{attr}` cannot be converted automatically.",
                suggestion="Migrate to Vertebra realtime WebSocket or Channels handlers.",
            )

    def _inspect_litestar_call_kwargs(self, node: ast.Call) -> None:
        for kw in node.keywords:
            if kw.arg is None:
                continue
            spec = _KW_DIAGNOSTICS.get(kw.arg)
            if spec is not None:
                self._emit_spec(kw, spec)

    def _rewrite_provide_call(self, node: ast.Call, binding: _ImportBinding) -> None:
        self._handled_name_nodes.add(id(node.func))
        target_callee = binding.local_name if binding.aliased else "Provider"

        has_starred_kw = any(kw.arg is None for kw in node.keywords)
        use_cache_kw: ast.keyword | None = None
        dependency_kw: ast.keyword | None = None
        other_kws: list[ast.keyword] = []

        for kw in node.keywords:
            if kw.arg == "use_cache":
                use_cache_kw = kw
            elif kw.arg == "dependency":
                dependency_kw = kw
            else:
                other_kws.append(kw)

        scope_literal: str | None = None
        if use_cache_kw is not None:
            if isinstance(use_cache_kw.value, ast.Constant) and isinstance(use_cache_kw.value.value, bool):
                scope_literal = '"request"' if use_cache_kw.value.value else '"handler"'
            else:
                self._emit_diag(
                    use_cache_kw,
                    code="VTB201",
                    severity="warning",
                    message="Non-literal `use_cache=` in `Provide(...)` cannot be statically mapped to a Vertebra scope.",
                    suggestion='Replace `use_cache=...` with `scope="request"` (cached) or `scope="handler"` (uncached).',
                )
        elif has_starred_kw:
            self._emit_diag(
                node,
                code="VTB201",
                severity="warning",
                message="Unpacked `**kwargs` in `Provide(...)` may contain `use_cache`; scope could not be inferred statically.",
                suggestion='Pass explicit `scope="request"` or `scope="handler"` to `Provider(...)`.',
            )
        else:
            scope_literal = '"handler"'

        if scope_literal is None:
            if not binding.aliased and isinstance(node.func, ast.Name):
                func_start, func_end = self._index.span(node.func)
                self._edits.append(_TextEdit(start=func_start, end=func_end, replacement=target_callee))
            return

        parts: list[str] = [self._index.slice_node(arg) for arg in node.args]
        if dependency_kw is not None:
            dep_expr = self._index.slice_node(dependency_kw.value)
            if not parts:
                parts.append(dep_expr)
            else:
                parts.append(f"fn={dep_expr}")

        parts.append(f"scope={scope_literal}")
        for kw in other_kws:
            if kw.arg is None:
                parts.append(f"**{self._index.slice_node(kw.value)}")
            else:
                parts.append(f"{kw.arg}={self._index.slice_node(kw.value)}")

        start, end = self._index.span(node)
        self._edits.append(_TextEdit(start=start, end=end, replacement=f"{target_callee}({', '.join(parts)})"))

    def _rewrite_parameter_call(self, node: ast.Call) -> None:
        self._parameter_call_count += 1
        self._handled_name_nodes.add(id(node.func))

        location_kws = [kw for kw in node.keywords if kw.arg in _PARAM_LOCATION_TO_CLASS]
        if len(location_kws) != 1:
            self._has_unconverted_parameter_call = True
            if not location_kws:
                self._emit_diag(
                    node,
                    code="VTB202",
                    severity="warning",
                    message="Bare `Parameter(...)` has no `query=`, `header=`, or `cookie=` location keyword.",
                    suggestion="Replace with `QueryParameter(...)`, `HeaderParameter(...)`, `CookieParameter(...)`, or `PathParameter(...)`.",
                )
            else:
                self._emit_diag(
                    node,
                    code="VTB202",
                    severity="warning",
                    message="`Parameter(...)` specifies multiple location keywords and cannot be rewritten automatically.",
                    suggestion="Use a single typed parameter descriptor (`QueryParameter`, `HeaderParameter`, `CookieParameter`, or `PathParameter`).",
                )
            return

        loc_kw = location_kws[0]
        if loc_kw.arg is None:
            self._has_unconverted_parameter_call = True
            return
        target_class = _PARAM_LOCATION_TO_CLASS[loc_kw.arg]
        self._needed_param_classes.add(target_class)

        parts: list[str] = [self._index.slice_node(loc_kw.value)]
        parts.extend(self._index.slice_node(arg) for arg in node.args)
        for kw in node.keywords:
            if kw is loc_kw:
                continue
            if kw.arg is None:
                parts.append(f"**{self._index.slice_node(kw.value)}")
            else:
                parts.append(f"{kw.arg}={self._index.slice_node(kw.value)}")

        start, end = self._index.span(node)
        self._edits.append(_TextEdit(start=start, end=end, replacement=f"{target_class}({', '.join(parts)})"))

    def _inspect_function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        route_methods = self._extract_route_decorator_methods(node)
        if route_methods:
            self._inspect_route_handler(node, route_methods)

        state_params = self._find_state_annotated_params(node)
        if state_params:
            self._inspect_state_attribute_access(node, state_params)

    def _extract_route_decorator_methods(
        self,
        node: ast.FunctionDef | ast.AsyncFunctionDef,
    ) -> list[tuple[str, ast.expr]]:
        matched: list[tuple[str, ast.expr]] = []
        for dec in node.decorator_list:
            callee = dec.func if isinstance(dec, ast.Call) else dec
            binding = self._resolve_call_binding(callee)
            if binding is not None and binding.original_name in _ROUTE_DECORATOR_NAMES:
                matched.append((binding.original_name, dec))
                continue
            attr_info = self._resolve_module_attr_call(callee)
            if attr_info is not None and attr_info[1] in _ROUTE_DECORATOR_NAMES:
                matched.append((attr_info[1], dec))
        return matched

    def _inspect_route_handler(
        self,
        node: ast.FunctionDef | ast.AsyncFunctionDef,
        route_decorators: list[tuple[str, ast.expr]],
    ) -> None:
        has_body_method = False
        for method_name, dec in route_decorators:
            if method_name in _BODY_ROUTE_DECORATOR_NAMES or (
                method_name == "route" and _route_decorator_accepts_body(dec)
            ):
                has_body_method = True

            if method_name == "post" and not _decorator_has_kwarg(dec, "status_code"):
                self._emit_diag(
                    dec,
                    code="VTB101",
                    severity="info",
                    message="`@post(...)` defaults to HTTP 201 in Litestar but HTTP 200 in Vertebra.",
                    suggestion="Pass `status_code=201` explicitly if 201 Created is expected.",
                )
            elif method_name == "delete" and not _decorator_has_kwarg(dec, "status_code"):
                self._emit_diag(
                    dec,
                    code="VTB102",
                    severity="info",
                    message="`@delete(...)` defaults to HTTP 204 in Litestar but HTTP 200 in Vertebra.",
                    suggestion="Pass `status_code=204` explicitly if 204 No Content is expected.",
                )

        all_args = _collect_args_with_defaults(node.args)
        for arg, default_node in all_args:
            if arg.annotation is None and arg.arg in _RESERVED_PARAM_SUGGESTIONS:
                self._emit_diag(
                    arg,
                    code="VTB208",
                    severity="warning",
                    message=f"Unannotated reserved parameter `{arg.arg}` is not injected by name in Vertebra.",
                    suggestion=_RESERVED_PARAM_SUGGESTIONS[arg.arg],
                )
            if has_body_method and arg.arg == "data" and arg.annotation is not None:
                self._maybe_rewrite_body_param(arg.annotation, default_node)

    def _maybe_rewrite_body_param(self, annotation: ast.expr, default_node: ast.expr | None) -> None:
        if default_node is not None and _is_explicit_param_or_di_call(default_node):
            return
        if _annotation_skips_request_body(annotation):
            return

        start, end = self._index.span(annotation)
        original = self._index.slice_node(annotation)
        if isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
            inner = annotation.value.strip()
            if _string_annotation_skips_request_body(inner):
                return
            replacement = repr(f"RequestBody[{inner}]")
        else:
            replacement = f"RequestBody[{original}]"

        self._edits.append(_TextEdit(start=start, end=end, replacement=replacement))
        self._needs_request_body = True

    def _find_state_annotated_params(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> set[str]:
        state_local_names = {
            name
            for name, binding in self._bindings.items()
            if binding.original_name == "State"
            and binding.source_module in ("litestar", "litestar.datastructures", "litestar.datastructures.state")
        }
        if not state_local_names:
            return set()

        matched: set[str] = set()
        for arg, _ in _collect_args_with_defaults(node.args):
            if arg.annotation is not None and _annotation_mentions_any(arg.annotation, state_local_names):
                matched.add(arg.arg)
        return matched

    def _inspect_state_attribute_access(
        self,
        func_node: ast.FunctionDef | ast.AsyncFunctionDef,
        state_params: set[str],
    ) -> None:
        visitor = _StateAttributeVisitor(state_params)
        for stmt in func_node.body:
            visitor.visit(stmt)
        for attr_node, param_name, attr_name in visitor.hits:
            self._emit_diag(
                attr_node,
                code="VTB207",
                severity="warning",
                message=f"Attribute access `{param_name}.{attr_name}` on `State` is not supported in Vertebra (`State` is a `dict`).",
                suggestion=f"Use `{param_name}[{attr_name!r}]` or `{param_name}.get({attr_name!r})` instead.",
            )

    def _inspect_class(self, node: ast.ClassDef) -> None:
        is_controller = False
        for base in node.bases:
            binding = self._resolve_call_binding(base)
            if binding is not None and binding.original_name == "Controller":
                is_controller = True
                break
        if not is_controller:
            return

        for stmt in node.body:
            target_names: list[str] = []
            if isinstance(stmt, ast.Assign):
                target_names.extend(target.id for target in stmt.targets if isinstance(target, ast.Name))
            elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                target_names.append(stmt.target.id)
            for name in target_names:
                if name in _CONTROLLER_ATTR_DIAGNOSTICS:
                    spec = _KW_DIAGNOSTICS.get(name)
                    if spec is not None:
                        self._emit_spec(stmt, spec)

    def _phase_rename_references(self) -> None:
        rename_map: dict[str, str] = {}
        for local_name, binding in self._bindings.items():
            if binding.aliased or binding.target_name is None:
                continue
            if binding.target_name != binding.local_name:
                rename_map[local_name] = binding.target_name

        if not rename_map:
            return

        visitor = _ReferenceRenameVisitor(rename_map, self._handled_name_nodes)
        visitor.visit(self._tree)
        for name_node, replacement in visitor.name_edits:
            start, end = self._index.span(name_node)
            self._edits.append(_TextEdit(start=start, end=end, replacement=replacement))
        for const_node, replacement in visitor.string_annotation_edits:
            start, end = self._index.span(const_node)
            original = self._index.slice_node(const_node)
            quote = original[0] if original and original[0] in ("'", '"') else '"'
            self._edits.append(_TextEdit(start=start, end=end, replacement=f"{quote}{replacement}{quote}"))

    def _phase_build_import_edits(self) -> None:
        request_body_pending = self._needs_request_body and "RequestBody" not in self._existing_vertebra_names
        merged_request_body = False

        for node in self._deferred_import_nodes:
            if node.module is None:
                continue
            module = node.module
            grouped: dict[str, list[tuple[str, str | None]]] = {}
            kept_original: list[tuple[str, str | None]] = []

            for alias in node.names:
                if alias.name == "*":
                    kept_original.append(("*", None))
                    self._emit_diag(
                        node,
                        code="VTB212",
                        severity="warning",
                        message=f"Wildcard import `from {module} import *` cannot be rewritten automatically.",
                        suggestion="Replace wildcard imports with explicit symbol imports before converting.",
                    )
                    continue

                if module in ("litestar.params", "litestar") and alias.name == "Parameter":
                    self._handle_parameter_import_alias(node, alias, grouped, kept_original)
                    continue

                rule, diag_spec = _classify_import_symbol(module, alias.name)
                if diag_spec is not None:
                    self._emit_spec(node, diag_spec)

                if rule is not None:
                    dest_name = rule.target_name or alias.name
                    grouped.setdefault(rule.module, []).append((dest_name, alias.asname))
                else:
                    kept_original.append((alias.name, alias.asname))

            if (
                request_body_pending
                and not merged_request_body
                and id(node) in self._top_level_imports
                and "vertebra" in grouped
            ):
                grouped["vertebra"].append(("RequestBody", None))
                merged_request_body = True

            indent = self._index.line_indent(node.lineno)
            new_lines: list[str] = []
            for target_mod in sorted(grouped):
                new_lines.append(
                    _format_import_from(
                        target_mod,
                        grouped[target_mod],
                        indent,
                        include_first_indent=bool(new_lines),
                    )
                )
            if kept_original:
                new_lines.append(
                    _format_import_from(
                        module,
                        kept_original,
                        indent,
                        include_first_indent=bool(new_lines),
                    )
                )

            replacement = "\n".join(new_lines)
            start, end = self._index.span(node)
            original_text = self._index.slice_node(node)
            if replacement != original_text:
                self._edits.append(_TextEdit(start=start, end=end, replacement=replacement))

        if request_body_pending and not merged_request_body:
            self._inject_request_body_import()

    def _handle_parameter_import_alias(
        self,
        node: ast.ImportFrom,
        alias: ast.alias,
        grouped: dict[str, list[tuple[str, str | None]]],
        kept_original: list[tuple[str, str | None]],
    ) -> None:
        if self._needed_param_classes:
            for cls_name in sorted(self._needed_param_classes):
                grouped.setdefault("vertebra", []).append((cls_name, None))
            if self._has_unconverted_parameter_call:
                kept_original.append((alias.name, alias.asname))
            return

        kept_original.append((alias.name, alias.asname))
        if self._parameter_call_count == 0:
            self._emit_diag(
                node,
                code="VTB202",
                severity="warning",
                message="Imported `Parameter` has no convertible `Parameter(query=/header=/cookie=...)` calls in this file.",
                suggestion="Replace with `QueryParameter`, `HeaderParameter`, `CookieParameter`, or `PathParameter` from `vertebra`.",
            )

    def _inject_request_body_import(self) -> None:
        if self._existing_vertebra_import_node is not None:
            node = self._existing_vertebra_import_node
            aliases = [(alias.name, alias.asname) for alias in node.names]
            aliases.append(("RequestBody", None))
            indent = self._index.line_indent(node.lineno)
            replacement = _format_import_from("vertebra", aliases, indent, include_first_indent=False)
            start, end = self._index.span(node)
            self._edits.append(_TextEdit(start=start, end=end, replacement=replacement))
            return

        insert_at = _find_import_insertion_offset(self._tree, self._index)
        self._edits.append(_TextEdit(start=insert_at, end=insert_at, replacement="from vertebra import RequestBody\n"))

    def _resolve_call_binding(self, expr: ast.expr) -> _ImportBinding | None:
        if isinstance(expr, ast.Name):
            return self._bindings.get(expr.id)
        return None

    def _resolve_module_attr_call(self, expr: ast.expr) -> tuple[str, str] | None:
        if isinstance(expr, ast.Attribute) and isinstance(expr.value, ast.Name):
            mod = self._litestar_module_aliases.get(expr.value.id)
            if mod is not None:
                return mod, expr.attr
        return None
