"""Rewrite Litestar source files while preserving formatting outside edited spans."""

import ast

from vertebra.cli._convert.models import (
    ConversionDiagnostic,
    DiagnosticSeverity,
    FileConversionResult,
    _CustomClassInfo,
    _DiagSpec,
    _DTOClassInfo,
    _DTOConfigSpec,
    _ImportBinding,
    _ModelClassInfo,
    _SourceIndex,
    _TextEdit,
)
from vertebra.cli._convert.rules import (
    _BODY_ROUTE_DECORATOR_NAMES,
    _CONTROLLER_HANDLED_ATTRS,
    _CONVERTED_IMPORT_SENTINEL,
    _HOOK_KW_NAMES,
    _KW_DIAGNOSTICS,
    _PARAM_LOCATION_TO_CLASS,
    _RESERVED_PARAM_SUGGESTIONS,
    _ROUTE_DECORATOR_NAMES,
    _TEMPLATE_WARNING_ENGINES,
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
    _build_parent_map,
    _collect_args_with_defaults,
    _decorator_has_kwarg,
    _extract_class_fields,
    _extract_dto_config,
    _extract_simple_name,
    _find_enclosing_stmt,
    _find_helpers_insertion_offset,
    _find_import_insertion_offset,
    _format_import_from,
    _format_struct_field,
    _is_explicit_param_or_di_call,
    _ReferenceRenameVisitor,
    _rewrite_call_kwarg_edits,
    _route_decorator_accepts_body,
    _StateAttributeVisitor,
    _string_annotation_skips_request_body,
)

__all__ = ("convert_source",)

_RESPONSE_CACHE_POSITIONAL_PARAMS: tuple[str, ...] = (
    "default_expiration",
    "key_builder",
    "store",
    "cache_response_filter",
)

_HELPER_HOOKS_MIDDLEWARE = """def _vtb_hooks_middleware(
    *,
    before_request: Any = None,
    after_request: Any = None,
    after_response: Any = None,
) -> Any:
    async def _middleware(request: Request, call_next: NextHandler) -> Response:
        if before_request is not None:
            early = before_request(request)
            if inspect.isawaitable(early):
                early = await early
            if early is not None:
                if isinstance(early, Response):
                    response = early
                elif isinstance(early, bytes):
                    response = Response(200, early, request_id=request.request_id)
                elif isinstance(early, str):
                    response = Response(
                        200,
                        early.encode("utf-8"),
                        [("content-type", "text/plain; charset=utf-8")],
                        request.request_id,
                    )
                else:
                    response = Response(
                        200,
                        msgspec.json.encode(early),
                        [("content-type", "application/json")],
                        request.request_id,
                    )
                if after_request is not None:
                    updated = after_request(response)
                    if inspect.isawaitable(updated):
                        updated = await updated
                    response = updated
                if after_response is not None:
                    done = after_response(request)
                    if inspect.isawaitable(done):
                        await done
                return response
        response = await call_next(request)
        if after_request is not None:
            updated = after_request(response)
            if inspect.isawaitable(updated):
                updated = await updated
            response = updated
        if after_response is not None:
            done = after_response(request)
            if inspect.isawaitable(done):
                await done
        return response

    return _middleware"""

_HELPER_DTO_SPEC = """class _VtbDtoSpec(msgspec.Struct, frozen=True):
    model: Any
    exclude: frozenset[str] = frozenset()
    include: frozenset[str] = frozenset()
    rename_fields: dict[str, str] = msgspec.field(default_factory=dict)
    rename_strategy: str | None = None
    partial: bool = False
    forbid_unknown_fields: bool = False"""

_HELPER_RETURN_DTO_MIDDLEWARE = """def _vtb_apply_dto_projection(item: Any, dto_type: Any) -> Any:
    if not isinstance(item, dict):
        return item
    if isinstance(dto_type, type) and issubclass(dto_type, msgspec.Struct):
        mapped = {
            f.encode_name: item[f.name] if f.name in item else item[f.encode_name]
            for f in msgspec.structs.fields(dto_type)
            if f.name in item or f.encode_name in item
        }
        return msgspec.convert(mapped, type=dto_type)
    if isinstance(dto_type, _VtbDtoSpec):
        out: dict[str, Any] = {}
        for key, val in item.items():
            if dto_type.include and key not in dto_type.include:
                continue
            if key in dto_type.exclude:
                continue
            out[dto_type.rename_fields.get(key, key)] = val
        return out
    return item


def _vtb_return_dto_middleware(dto_type: Any) -> Any:
    async def _middleware(request: Request, call_next: NextHandler) -> Response:
        response = await call_next(request)
        if response.status < 400 and response.body:
            content_type = ""
            for k, v in response.headers:
                if k.lower() == b"content-type":
                    content_type = v.decode("latin-1").lower()
                    break
            if "application/json" in content_type or not content_type:
                decoded = msgspec.json.decode(response.body)
                if isinstance(decoded, list):
                    projected: Any = [_vtb_apply_dto_projection(entry, dto_type) for entry in decoded]
                else:
                    projected = _vtb_apply_dto_projection(decoded, dto_type)
                headers = [(k, v) for k, v in response.headers if k.lower() != b"content-length"]
                return Response(
                    response.status,
                    msgspec.json.encode(projected),
                    headers,
                    request.request_id,
                )
        return response

    return _middleware"""

_HELPER_REQUEST_WRAPPER = """class _VtbRequestWrapper:
    def __init__(self, request: Request) -> None:
        self._request = request

    def __getattr__(self, name: str) -> Any:
        return getattr(self._request, name)"""

_HELPER_RESPONSE_BASE = """_vtb_direct_response_flag: contextvars.ContextVar[list[bool] | None] = contextvars.ContextVar(
    "_vtb_direct_response_flag",
    default=None,
)


class _VtbResponseBase:
    media_type: str | None = None
    status_code: int = 200
    headers: dict[str, str] | None = None

    def __new__(
        cls,
        content: Any = None,
        *,
        status_code: int | None = None,
        headers: dict[str, str] | list[tuple[str, str]] | None = None,
        media_type: str | None = None,
    ) -> Response:
        flag = _vtb_direct_response_flag.get()
        if flag is not None:
            flag[0] = True
        inst = object.__new__(cls)
        resolved_status = cls.status_code if status_code is None else status_code
        resolved_media_type = cls.media_type if media_type is None else media_type
        merged: dict[str, str] = dict(cls.headers or {})
        if isinstance(headers, dict):
            merged.update(headers)
        elif headers is not None:
            merged.update(dict(headers))
        body = inst.render(content)
        hdrs = list(merged.items())
        if resolved_media_type is not None and not any(k.lower() == "content-type" for k, _ in hdrs):
            hdrs.append(("content-type", resolved_media_type))
        return Response(resolved_status, body, hdrs or None)

    def render(self, content: Any) -> bytes:
        if isinstance(content, bytes):
            return content
        if isinstance(content, str):
            return content.encode("utf-8")
        if content is None:
            return b""
        return msgspec.json.encode(content)"""

_HELPER_RESPONSE_CLASS_MIDDLEWARE = """def _vtb_response_class_middleware(response_cls: Any) -> Any:
    async def _middleware(request: Request, call_next: NextHandler) -> Response:
        flag_box = [False]
        token = _vtb_direct_response_flag.set(flag_box)
        try:
            response = await call_next(request)
        finally:
            _vtb_direct_response_flag.reset(token)
        if flag_box[0]:
            return response
        if isinstance(response_cls, type) and issubclass(response_cls, _VtbResponseBase):
            media_type = getattr(response_cls, "media_type", None)
            if media_type is not None:
                response.set_header("content-type", media_type)
            default_headers = getattr(response_cls, "headers", None)
            if isinstance(default_headers, dict):
                for name, value in default_headers.items():
                    response.set_header_if_absent(str(name), str(value))
            custom_render = getattr(response_cls, "render", None)
            if (
                response.status < 400
                and custom_render is not None
                and custom_render is not _VtbResponseBase.render
                and response.body
            ):
                try:
                    decoded = msgspec.json.decode(response.body)
                except Exception:
                    decoded = response.body
                rendered = response_cls(decoded, status_code=response.status)
                for k, v in response.headers:
                    name = k.decode("latin-1")
                    if name.lower() not in ("content-type", "content-length"):
                        rendered.set_header_if_absent(name, v.decode("latin-1"))
                return rendered
        return response

    return _middleware"""

_HELPER_TEMPLATE_ENV = "_vtb_template_env: Environment | None = None"

_HELPER_CONFIGURE_TEMPLATES = """def _vtb_configure_templates(
    *,
    directory: Any = None,
    instance: Any = None,
    engine_callback: Any = None,
) -> None:
    global _vtb_template_env
    if instance is not None and isinstance(instance, Environment):
        env = instance
    elif instance is not None and hasattr(instance, "engine"):
        env = instance.engine
    elif directory is not None:
        dirs = [str(d) for d in directory] if isinstance(directory, (list, tuple)) else str(directory)
        env = Environment(loader=FileSystemLoader(dirs), autoescape=True)
    else:
        env = Environment(autoescape=True)
    if engine_callback is not None:
        engine_callback(env)
    _vtb_template_env = env"""

_HELPER_RENDER_TEMPLATE = """def _vtb_render_template(
    template_name: str | None = None,
    *,
    template_str: str | None = None,
    context: dict[str, Any] | None = None,
    status_code: int = 200,
    headers: dict[str, str] | list[tuple[str, str]] | None = None,
    media_type: str | None = None,
    encoding: str = "utf-8",
    **_extra: Any,
) -> Response:
    ctx = context or {}
    if template_str is not None:
        env = _vtb_template_env or Environment(autoescape=True)
        rendered = env.from_string(template_str).render(**ctx)
    elif template_name is not None:
        if _vtb_template_env is None:
            msg = "Template environment is not configured"
            raise RuntimeError(msg)
        rendered = _vtb_template_env.get_template(template_name).render(**ctx)
    else:
        rendered = ""
    resolved_media = media_type or f"text/html; charset={encoding}"
    hdrs: list[tuple[str, str]] = list(headers.items()) if isinstance(headers, dict) else list(headers or ())
    if not any(k.lower() == "content-type" for k, _ in hdrs):
        hdrs.append(("content-type", resolved_media))
    return Response(status_code, rendered.encode(encoding), hdrs)"""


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
    """Multi-phase AST analyzer and source-span editor for a single Litestar Python module."""

    __slots__ = (
        "_abstract_dto_classes",
        "_bindings",
        "_controller_dto_by_func",
        "_custom_request_classes",
        "_custom_response_classes",
        "_deferred_import_nodes",
        "_diag_keys",
        "_diagnostics",
        "_dto_classes",
        "_dto_data_dto_names",
        "_edits",
        "_existing_jinja_import_node",
        "_existing_jinja_names",
        "_existing_native_import_node",
        "_existing_native_names",
        "_existing_plain_imports",
        "_existing_typing_import_node",
        "_existing_typing_names",
        "_existing_vertebra_import_node",
        "_existing_vertebra_names",
        "_external_dto_classes",
        "_handled_name_nodes",
        "_handled_template_config_calls",
        "_has_unconverted_parameter_call",
        "_index",
        "_litestar_module_aliases",
        "_model_classes",
        "_needed_configure_templates",
        "_needed_dto_spec",
        "_needed_hooks_middleware",
        "_needed_jinja_import",
        "_needed_msgspec_import",
        "_needed_native_symbols",
        "_needed_param_classes",
        "_needed_plain_imports",
        "_needed_render_template",
        "_needed_request_wrapper",
        "_needed_response_base",
        "_needed_response_class_middleware",
        "_needed_return_dto_middleware",
        "_needed_typing_any",
        "_needed_vertebra_symbols",
        "_parameter_call_count",
        "_parent_map",
        "_path",
        "_template_config_vars",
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
        self._existing_native_names: set[str] = set()
        self._existing_native_import_node: ast.ImportFrom | None = None
        self._existing_typing_names: set[str] = set()
        self._existing_typing_import_node: ast.ImportFrom | None = None
        self._existing_jinja_names: set[str] = set()
        self._existing_jinja_import_node: ast.ImportFrom | None = None
        self._existing_plain_imports: set[str] = set()

        self._parent_map: dict[int, ast.AST] = {}
        self._model_classes: dict[str, _ModelClassInfo] = {}
        self._dto_classes: dict[str, _DTOClassInfo] = {}
        self._external_dto_classes: set[str] = set()
        self._abstract_dto_classes: dict[str, ast.ClassDef] = {}
        self._custom_request_classes: dict[str, _CustomClassInfo] = {}
        self._custom_response_classes: dict[str, _CustomClassInfo] = {}
        self._controller_dto_by_func: dict[int, str] = {}
        self._dto_data_dto_names: set[str] = set()
        self._template_config_vars: dict[str, ast.Call] = {}
        self._handled_template_config_calls: set[int] = set()

        self._needed_param_classes: set[str] = set()
        self._has_unconverted_parameter_call: bool = False
        self._parameter_call_count: int = 0
        self._needed_vertebra_symbols: set[str] = set()
        self._needed_native_symbols: set[str] = set()
        self._needed_plain_imports: set[str] = set()
        self._needed_msgspec_import: bool = False
        self._needed_typing_any: bool = False
        self._needed_jinja_import: bool = False

        self._needed_hooks_middleware: bool = False
        self._needed_return_dto_middleware: bool = False
        self._needed_dto_spec: bool = False
        self._needed_request_wrapper: bool = False
        self._needed_response_base: bool = False
        self._needed_response_class_middleware: bool = False
        self._needed_configure_templates: bool = False
        self._needed_render_template: bool = False

        self._handled_name_nodes: set[int] = set()
        self._deferred_import_nodes: list[ast.ImportFrom] = []

    def run(self) -> tuple[str, int, list[ConversionDiagnostic]]:
        """Analyze the module, generate non-overlapping span edits, and apply them bottom-to-top."""
        self._phase_collect_imports()
        self._phase_analyze_definitions()
        self._phase_analyze_calls_and_handlers()
        self._phase_rewrite_definitions()
        self._phase_rename_references()
        self._phase_build_import_edits()
        self._phase_emit_helpers()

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
            if alias.asname is None:
                self._existing_plain_imports.add(mod)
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

        if module == "vertebra._vertebra":
            for alias in node.names:
                self._existing_native_names.add(alias.asname or alias.name)
            if id(node) in self._top_level_imports and self._existing_native_import_node is None:
                self._existing_native_import_node = node
            return

        if module == "typing":
            for alias in node.names:
                self._existing_typing_names.add(alias.asname or alias.name)
            if id(node) in self._top_level_imports and self._existing_typing_import_node is None:
                self._existing_typing_import_node = node
            return

        if module == "jinja2":
            for alias in node.names:
                self._existing_jinja_names.add(alias.asname or alias.name)
            if id(node) in self._top_level_imports and self._existing_jinja_import_node is None:
                self._existing_jinja_import_node = node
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

    def _is_bound_symbol(self, expr: ast.expr, original_names: set[str], module_prefixes: tuple[str, ...]) -> bool:
        binding = self._resolve_call_binding(expr)
        if binding is not None:
            return binding.original_name in original_names and any(
                binding.source_module == prefix or binding.source_module.startswith(f"{prefix}.")
                for prefix in module_prefixes
            )
        attr_info = self._resolve_module_attr_call(expr)
        if attr_info is not None:
            return attr_info[1] in original_names and any(
                attr_info[0] == prefix or attr_info[0].startswith(f"{prefix}.") for prefix in module_prefixes
            )
        return False

    def _phase_analyze_definitions(self) -> None:
        self._parent_map = _build_parent_map(self._tree)

        for node in ast.walk(self._tree):
            if (
                isinstance(node, ast.Assign)
                and len(node.targets) == 1
                and isinstance(node.targets[0], ast.Name)
                and isinstance(node.value, ast.Call)
                and self._is_bound_symbol(
                    node.value.func,
                    {"TemplateConfig"},
                    ("litestar", "litestar.template"),
                )
            ):
                self._template_config_vars[node.targets[0].id] = node.value

            if not isinstance(node, ast.ClassDef):
                continue

            self._model_classes[node.name] = _ModelClassInfo(
                name=node.name,
                fields=_extract_class_fields(node, self._index),
            )

            dto_registered = False
            for base in node.bases:
                if isinstance(base, ast.Subscript) and self._is_bound_symbol(
                    base.value,
                    {"MsgspecDTO", "DataclassDTO"},
                    ("litestar.dto",),
                ):
                    base_kind = (
                        "MsgspecDTO"
                        if self._is_bound_symbol(base.value, {"MsgspecDTO"}, ("litestar.dto",))
                        else "DataclassDTO"
                    )
                    model_name = _extract_simple_name(base.slice)
                    cfg_spec, cfg_stmt = self._extract_dto_class_config(node)
                    self._dto_classes[node.name] = _DTOClassInfo(
                        name=node.name,
                        base_kind=base_kind,
                        model_name=model_name,
                        config=cfg_spec,
                        node=node,
                        config_stmt=cfg_stmt,
                    )
                    dto_registered = True
                    break
                if (
                    isinstance(base, ast.Subscript)
                    and self._is_bound_symbol(base.value, {"AbstractDTO"}, ("litestar.dto",))
                ) or self._is_bound_symbol(base, {"AbstractDTO"}, ("litestar.dto",)):
                    self._abstract_dto_classes[node.name] = node
                    dto_registered = True
                    break
            if dto_registered:
                continue

            for base in node.bases:
                if self._is_bound_symbol(base, {"Request"}, ("litestar", "litestar.connection")):
                    self._custom_request_classes[node.name] = _CustomClassInfo(
                        name=node.name,
                        kind="request",
                        node=node,
                        base_node=base,
                        has_complex_overrides=self._has_complex_request_overrides(node),
                    )
                    break
                if self._is_bound_symbol(base, {"Response"}, ("litestar", "litestar.response")):
                    self._custom_response_classes[node.name] = _CustomClassInfo(
                        name=node.name,
                        kind="response",
                        node=node,
                        base_node=base,
                        has_complex_overrides=self._has_complex_response_overrides(node),
                    )
                    break

            if any(
                self._is_bound_symbol(base, {"Controller"}, ("litestar", "litestar.controller")) for base in node.bases
            ):
                ctrl_dto = self._find_controller_dto_attr(node)
                if ctrl_dto is not None:
                    for stmt in node.body:
                        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                            self._controller_dto_by_func[id(stmt)] = ctrl_dto

        for dto_name, dto_info in self._dto_classes.items():
            if dto_info.model_name not in self._model_classes or dto_info.config.dynamic:
                self._external_dto_classes.add(dto_name)

    def _extract_dto_class_config(self, node: ast.ClassDef) -> tuple[_DTOConfigSpec, ast.stmt | None]:
        for stmt in node.body:
            val: ast.expr | None = None
            target_id: str | None = None
            if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
                target_id = stmt.targets[0].id
                val = stmt.value
            elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                target_id = stmt.target.id
                val = stmt.value
            if (
                target_id == "config"
                and isinstance(val, ast.Call)
                and self._is_bound_symbol(val.func, {"DTOConfig"}, ("litestar.dto",))
            ):
                return _extract_dto_config(val, self._index), stmt
        return _extract_dto_config(ast.Call(func=ast.Name(id="DTOConfig"), args=[], keywords=[]), self._index), None

    def _find_controller_dto_attr(self, node: ast.ClassDef) -> str | None:
        for stmt in node.body:
            val: ast.expr | None = None
            target_id: str | None = None
            if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
                target_id = stmt.targets[0].id
                val = stmt.value
            elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                target_id = stmt.target.id
                val = stmt.value
            if target_id == "dto" and isinstance(val, ast.Name) and val.id in self._dto_classes:
                return val.id
        return None

    def _has_complex_request_overrides(self, node: ast.ClassDef) -> bool:
        for stmt in node.body:
            if isinstance(stmt, ast.AsyncFunctionDef):
                return True
            if isinstance(stmt, ast.FunctionDef) and stmt.name == "__init__":
                return True
        return False

    def _has_complex_response_overrides(self, node: ast.ClassDef) -> bool:
        for stmt in node.body:
            if isinstance(stmt, ast.AsyncFunctionDef):
                return True
            if isinstance(stmt, ast.FunctionDef) and stmt.name != "render":
                return True
        return False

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

        if binding.original_name == "ResponseCacheConfig" and binding.source_module in (
            "litestar",
            "litestar.config",
            "litestar.config.response_cache",
        ):
            self._rewrite_response_cache_config_call(node)
            return

        if binding.original_name == "TemplateConfig" and binding.source_module in (
            "litestar",
            "litestar.template",
            "litestar.template.config",
        ):
            if id(node) not in self._handled_template_config_calls:
                self._rewrite_template_config_call(node)
            return

        if binding.original_name == "Template" and (
            binding.source_module in ("litestar", "litestar.response")
            or binding.source_module.startswith("litestar.response.")
        ):
            self._rewrite_template_call(node)
            return

        if binding.original_name in ("Litestar", "Router") or binding.original_name in _ROUTE_DECORATOR_NAMES:
            self._rewrite_layer_call(node)

    def _inspect_module_attr_call(self, node: ast.Call, module: str, attr: str) -> None:
        if attr in ("Litestar", "Router") or attr in _ROUTE_DECORATOR_NAMES:
            self._rewrite_layer_call(node)
        elif attr == "ResponseCacheConfig" and module in (
            "litestar",
            "litestar.config",
            "litestar.config.response_cache",
        ):
            self._rewrite_response_cache_config_call(node)
        elif attr == "TemplateConfig" and module in ("litestar", "litestar.template", "litestar.template.config"):
            if id(node) not in self._handled_template_config_calls:
                self._rewrite_template_config_call(node)
        elif attr == "Template" and (module == "litestar.response" or module.startswith("litestar.response.")):
            self._rewrite_template_call(node)
        if module == "litestar" and attr in _WEBSOCKET_SYMBOLS:
            self._emit_diag(
                node,
                code="VTB306",
                severity="unconvertible",
                message=f"Litestar WebSocket decorator/handler `{attr}` cannot be converted automatically.",
                suggestion="Migrate to Vertebra realtime WebSocket or Channels handlers.",
            )

    def _rewrite_response_cache_config_call(self, node: ast.Call) -> None:
        for idx, arg in enumerate(node.args):
            if idx >= len(_RESPONSE_CACHE_POSITIONAL_PARAMS):
                break
            param_name = _RESPONSE_CACHE_POSITIONAL_PARAMS[idx]
            start, end = self._index.span(arg)
            self._edits.append(
                _TextEdit(
                    start=start,
                    end=end,
                    replacement=f"{param_name}={self._index.slice_node(arg)}",
                )
            )

    def _format_template_config_args(self, node: ast.Call) -> tuple[str, bool]:
        """Extract ``_vtb_configure_templates(...)`` arguments and report whether a warning engine is used."""
        parts: list[str] = []
        has_warning_engine = False

        if node.args:
            parts.append(f"directory={self._index.slice_node(node.args[0])}")

        for kw in node.keywords:
            if kw.arg is None:
                parts.append(f"**{self._index.slice_node(kw.value)}")
                continue
            if kw.arg == "engine":
                engine_name = _extract_simple_name(kw.value.func if isinstance(kw.value, ast.Call) else kw.value)
                if engine_name in _TEMPLATE_WARNING_ENGINES:
                    has_warning_engine = True
                    self._emit_diag(
                        kw,
                        code="VTB302",
                        severity="warning",
                        message=f"Litestar template engine `{engine_name}` requires manual engine wiring in Vertebra.",
                        suggestion="Configure the template engine explicitly or migrate templates to Jinja2 / Inertia / HTMX.",
                    )
                elif (
                    engine_name is not None
                    and engine_name != "JinjaTemplateEngine"
                    and not (isinstance(kw.value, ast.Constant) and kw.value.value is None)
                ):
                    has_warning_engine = True
                    self._emit_diag(
                        kw,
                        code="VTB302",
                        severity="warning",
                        message=f"Custom template engine `{engine_name}` requires manual engine wiring in Vertebra.",
                        suggestion="Configure a `jinja2.Environment` or custom renderer directly.",
                    )
                continue
            if kw.arg == "instance":
                if (
                    isinstance(kw.value, ast.Call)
                    and isinstance(kw.value.func, ast.Attribute)
                    and kw.value.func.attr == "from_environment"
                    and kw.value.args
                ):
                    parts.append(f"instance={self._index.slice_node(kw.value.args[0])}")
                    continue
                parts.append(f"instance={self._index.slice_node(kw.value)}")
                continue
            parts.append(f"{kw.arg}={self._index.slice_node(kw.value)}")

        return ", ".join(parts), has_warning_engine

    def _rewrite_template_config_call(self, node: ast.Call) -> None:
        self._handled_name_nodes.add(id(node.func))
        args_str, _ = self._format_template_config_args(node)
        self._needed_configure_templates = True
        self._needed_jinja_import = True
        self._needed_typing_any = True
        start, end = self._index.span(node)
        self._edits.append(_TextEdit(start=start, end=end, replacement=f"_vtb_configure_templates({args_str})"))

    def _rewrite_template_call(self, node: ast.Call) -> None:
        self._handled_name_nodes.add(id(node.func))
        func_start, func_end = self._index.span(node.func)
        self._edits.append(_TextEdit(start=func_start, end=func_end, replacement="_vtb_render_template"))
        self._needed_render_template = True
        self._needed_jinja_import = True
        self._needed_native_symbols.add("Response")
        self._needed_typing_any = True
        for kw in node.keywords:
            if kw.arg == "background":
                self._emit_diag(
                    kw,
                    code="VTB309",
                    severity="warning",
                    message="`Template(background=...)` requires migrating background tasks to `vertebra.framework.queues`.",
                    suggestion="Use `BackgroundResponse` or `QueuePlugin` from `vertebra.framework.queues`.",
                )

    def _rewrite_layer_call(self, node: ast.Call) -> None:
        remove_kws: set[str] = set()
        replace_kws: dict[str, str] = {}
        append_list_kws: dict[str, list[str]] = {}
        append_dict_kws: dict[str, list[str]] = {}

        hooks: dict[str, str] = {}
        for kw in node.keywords:
            if kw.arg is None:
                continue
            if kw.arg in _HOOK_KW_NAMES:
                remove_kws.add(kw.arg)
                if not (isinstance(kw.value, ast.Constant) and kw.value.value is None):
                    hooks[kw.arg] = self._index.slice_node(kw.value)
                    if kw.arg == "after_response":
                        self._emit_diag(
                            kw,
                            code="VTB104",
                            severity="info",
                            message="Litestar `after_response=` converted to Vertebra middleware (runs before socket flush rather than post-send).",
                            suggestion="Use `vertebra.framework.queues` for asynchronous post-response tasks when needed.",
                        )
                continue

            if kw.arg == "dto":
                remove_kws.add("dto")
                self._validate_dto_expr(kw, is_return=False)
                continue

            if kw.arg == "return_dto":
                remove_kws.add("return_dto")
                mw_expr = self._handle_return_dto_expr(kw)
                if mw_expr is not None:
                    append_list_kws.setdefault("middleware", []).append(mw_expr)
                continue

            if kw.arg == "request_class":
                remove_kws.add("request_class")
                dep_entry = self._handle_request_class_expr(kw)
                if dep_entry is not None:
                    append_dict_kws.setdefault("dependencies", []).append(dep_entry)
                continue

            if kw.arg == "response_class":
                remove_kws.add("response_class")
                mw_expr = self._handle_response_class_expr(kw)
                if mw_expr is not None:
                    append_list_kws.setdefault("middleware", []).append(mw_expr)
                continue

            if kw.arg == "template_config":
                remove_kws.add("template_config")
                self._handle_template_config_kw(node, kw)
                continue

            spec = _KW_DIAGNOSTICS.get(kw.arg)
            if spec is not None:
                self._emit_spec(kw, spec)

        if hooks:
            hook_args = ", ".join(
                f"{name}={hooks[name]}"
                for name in ("before_request", "after_request", "after_response")
                if name in hooks
            )
            append_list_kws.setdefault("middleware", []).append(f"_vtb_hooks_middleware({hook_args})")
            self._mark_hooks_middleware_needed()

        if remove_kws or replace_kws or append_list_kws or append_dict_kws:
            self._edits.extend(
                _rewrite_call_kwarg_edits(
                    node,
                    self._index,
                    remove_kws=remove_kws,
                    replace_kws=replace_kws,
                    append_list_kws=append_list_kws,
                    append_dict_kws=append_dict_kws,
                )
            )

    def _mark_hooks_middleware_needed(self) -> None:
        self._needed_hooks_middleware = True
        self._needed_plain_imports.update(("inspect", "msgspec"))
        self._needed_typing_any = True
        self._needed_vertebra_symbols.add("NextHandler")
        self._needed_native_symbols.update(("Request", "Response"))

    def _validate_dto_expr(self, kw: ast.keyword | ast.stmt, *, is_return: bool) -> None:
        val = kw.value if isinstance(kw, (ast.keyword, ast.Assign, ast.AnnAssign)) else None
        if val is None or (isinstance(val, ast.Constant) and val.value is None):
            return
        if isinstance(val, ast.Name):
            if val.id in self._dto_classes:
                if val.id in self._external_dto_classes and not is_return:
                    info = self._dto_classes[val.id]
                    if info.config.exclude or info.config.include or info.config.partial:
                        self._emit_diag(
                            kw,
                            code="VTB301",
                            severity="warning",
                            message=f"DTO `{val.id}` wraps external model `{info.model_name}`; define its `msgspec.Struct` fields explicitly for request validation.",
                            suggestion="Replace with a concrete `msgspec.Struct` input model and `RequestBody[...]`.",
                        )
                return
            if self._is_bound_symbol(val, {"MsgspecDTO", "DataclassDTO"}, ("litestar.dto",)):
                return
        if isinstance(val, ast.Subscript) and self._is_bound_symbol(
            val.value, {"MsgspecDTO", "DataclassDTO"}, ("litestar.dto",)
        ):
            return
        self._emit_diag(
            kw,
            code="VTB301",
            severity="warning",
            message=f"Custom or dynamic DTO `{self._index.slice_node(val)}` cannot be statically projected.",
            suggestion="Model request/response payloads directly with `msgspec.Struct` and `RequestBody[...]`.",
        )

    def _handle_return_dto_expr(self, kw: ast.keyword | ast.stmt) -> str | None:
        val = kw.value if isinstance(kw, (ast.keyword, ast.Assign, ast.AnnAssign)) else None
        if val is None or (isinstance(val, ast.Constant) and val.value is None):
            return None
        if isinstance(val, ast.Name) and val.id in self._dto_classes:
            self._needed_return_dto_middleware = True
            self._needed_dto_spec = True
            self._needed_msgspec_import = True
            self._needed_typing_any = True
            self._needed_vertebra_symbols.add("NextHandler")
            self._needed_native_symbols.update(("Request", "Response"))
            return f"_vtb_return_dto_middleware({val.id})"
        if isinstance(val, ast.Name) and self._is_bound_symbol(val, {"MsgspecDTO", "DataclassDTO"}, ("litestar.dto",)):
            return None
        if isinstance(val, ast.Subscript) and self._is_bound_symbol(
            val.value, {"MsgspecDTO", "DataclassDTO"}, ("litestar.dto",)
        ):
            return None
        self._emit_diag(
            kw,
            code="VTB301",
            severity="warning",
            message=f"Custom or dynamic `return_dto={self._index.slice_node(val)}` requires manual migration.",
            suggestion="Return a dedicated `msgspec.Struct` response model instead.",
        )
        return None

    def _handle_request_class_expr(self, kw: ast.keyword | ast.stmt) -> str | None:
        val = kw.value if isinstance(kw, (ast.keyword, ast.Assign, ast.AnnAssign)) else None
        if val is None or (isinstance(val, ast.Constant) and val.value is None):
            return None
        if isinstance(val, ast.Name) and val.id in self._custom_request_classes:
            self._needed_vertebra_symbols.add("Provider")
            return f'{val.id}: Provider(_provide_{val.id}, scope="request", sync_to_thread=False)'
        self._emit_diag(
            kw,
            code="VTB304",
            severity="warning",
            message=f"External or unresolvable `request_class={self._index.slice_node(val)}` requires manual DI wiring.",
            suggestion="Use Vertebra's native `Request` (`vertebra._vertebra.Request`) or a `Provider` wrapping it.",
        )
        return None

    def _handle_response_class_expr(self, kw: ast.keyword | ast.stmt) -> str | None:
        val = kw.value if isinstance(kw, (ast.keyword, ast.Assign, ast.AnnAssign)) else None
        if val is None or (isinstance(val, ast.Constant) and val.value is None):
            return None
        if isinstance(val, ast.Name) and val.id in self._custom_response_classes:
            self._needed_response_class_middleware = True
            self._needed_response_base = True
            self._needed_plain_imports.add("contextvars")
            self._needed_msgspec_import = True
            self._needed_typing_any = True
            self._needed_vertebra_symbols.add("NextHandler")
            self._needed_native_symbols.update(("Request", "Response"))
            return f"_vtb_response_class_middleware({val.id})"
        self._emit_diag(
            kw,
            code="VTB304",
            severity="warning",
            message=f"External or unresolvable `response_class={self._index.slice_node(val)}` requires manual response adapter wiring.",
            suggestion="Use Vertebra's native `Response` (`vertebra._vertebra.Response`) or a response middleware.",
        )
        return None

    def _handle_template_config_kw(self, app_call: ast.Call, kw: ast.keyword) -> None:
        if isinstance(kw.value, ast.Constant) and kw.value.value is None:
            return
        if isinstance(kw.value, ast.Call) and self._is_bound_symbol(
            kw.value.func,
            {"TemplateConfig"},
            ("litestar", "litestar.template"),
        ):
            self._handled_template_config_calls.add(id(kw.value))
            args_str, _ = self._format_template_config_args(kw.value)
            self._needed_configure_templates = True
            self._needed_jinja_import = True
            self._needed_typing_any = True
            enclosing = _find_enclosing_stmt(app_call, self._parent_map)
            if enclosing is not None:
                stmt_start = self._index.offset(enclosing.lineno, 0)
                indent = self._index.line_indent(enclosing.lineno)
                self._edits.append(
                    _TextEdit(
                        start=stmt_start,
                        end=stmt_start,
                        replacement=f"{indent}_vtb_configure_templates({args_str})\n",
                    )
                )
            return
        if isinstance(kw.value, ast.Name) and kw.value.id in self._template_config_vars:
            return
        self._emit_diag(
            kw,
            code="VTB302",
            severity="warning",
            message="`template_config=` requires manual Jinja2/template environment configuration in Vertebra.",
            suggestion="Configure `jinja2.Environment` directly and return `Response(..., media_type='text/html')`.",
        )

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

    def _find_handler_dto_name(
        self,
        node: ast.FunctionDef | ast.AsyncFunctionDef,
        route_decorators: list[tuple[str, ast.expr]],
    ) -> str | None:
        for _, dec in route_decorators:
            if not isinstance(dec, ast.Call):
                continue
            for kw in dec.keywords:
                if kw.arg == "dto" and isinstance(kw.value, ast.Name) and kw.value.id in self._dto_classes:
                    return kw.value.id
        return self._controller_dto_by_func.get(id(node))

    def _rewrite_template_return_annotation(self, returns: ast.expr) -> None:
        if isinstance(returns, ast.Name) and self._is_bound_symbol(
            returns, {"Template"}, ("litestar", "litestar.response")
        ):
            start, end = self._index.span(returns)
            self._handled_name_nodes.add(id(returns))
            self._edits.append(_TextEdit(start=start, end=end, replacement="Response"))
            self._needed_native_symbols.add("Response")
            return
        if isinstance(returns, ast.Constant) and isinstance(returns.value, str):
            stripped = returns.value.strip()
            binding = self._bindings.get(stripped)
            if (
                binding is not None
                and binding.original_name == "Template"
                and (
                    binding.source_module in ("litestar", "litestar.response")
                    or binding.source_module.startswith("litestar.response.")
                )
            ):
                start, end = self._index.span(returns)
                orig = self._index.slice_node(returns)
                quote = orig[0] if orig and orig[0] in ("'", '"') else '"'
                self._edits.append(_TextEdit(start=start, end=end, replacement=f"{quote}Response{quote}"))
                self._needed_native_symbols.add("Response")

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

        if node.returns is not None:
            self._rewrite_template_return_annotation(node.returns)

        handler_dto_name = self._find_handler_dto_name(node, route_decorators)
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
            if arg.annotation is not None and self._maybe_rewrite_custom_request_param(arg.annotation):
                continue
            if arg.annotation is not None and self._maybe_rewrite_dto_data_param(
                node, arg.arg, arg.annotation, handler_dto_name
            ):
                continue
            if has_body_method and arg.arg == "data" and arg.annotation is not None:
                self._maybe_rewrite_body_param(arg.annotation, default_node, handler_dto_name)

    def _maybe_rewrite_custom_request_param(self, annotation: ast.expr) -> bool:
        target_name: str | None = None
        if isinstance(annotation, ast.Name) and annotation.id in self._custom_request_classes:
            target_name = annotation.id
        elif isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
            stripped = annotation.value.strip()
            if stripped in self._custom_request_classes:
                target_name = stripped
        if target_name is None:
            return False

        start, end = self._index.span(annotation)
        if isinstance(annotation, ast.Constant) and isinstance(annotation.value, str):
            replacement = repr(f"TypeDependency[{target_name}]")
        else:
            replacement = f"TypeDependency[{target_name}]"
        self._edits.append(_TextEdit(start=start, end=end, replacement=replacement))
        self._needed_vertebra_symbols.add("TypeDependency")
        return True

    def _maybe_rewrite_dto_data_param(
        self,
        func_node: ast.FunctionDef | ast.AsyncFunctionDef,
        param_name: str,
        annotation: ast.expr,
        handler_dto_name: str | None,
    ) -> bool:
        if not (
            isinstance(annotation, ast.Subscript)
            and self._is_bound_symbol(annotation.value, {"DTOData"}, ("litestar.dto",))
        ):
            return False
        inner_name = _extract_simple_name(annotation.slice)
        target_type: str | None = None
        if handler_dto_name is not None and handler_dto_name in self._dto_classes:
            dto_info = self._dto_classes[handler_dto_name]
            if dto_info.model_name in self._model_classes and not dto_info.config.dynamic:
                target_type = handler_dto_name
        if target_type is None:
            target_type = inner_name or self._index.slice_node(annotation.slice)

        if target_type in self._dto_classes and self._uses_dto_data_methods(func_node, param_name):
            self._dto_data_dto_names.add(target_type)
            self._needed_typing_any = True

        start, end = self._index.span(annotation)
        self._edits.append(_TextEdit(start=start, end=end, replacement=f"RequestBody[{target_type}]"))
        self._needed_vertebra_symbols.add("RequestBody")
        return True

    def _uses_dto_data_methods(self, func_node: ast.FunctionDef | ast.AsyncFunctionDef, param_name: str) -> bool:
        for child in ast.walk(func_node):
            if (
                isinstance(child, ast.Attribute)
                and isinstance(child.value, ast.Name)
                and child.value.id == param_name
                and child.attr in ("as_builtins", "create_instance", "update_instance")
            ):
                return True
        return False

    def _maybe_rewrite_body_param(
        self,
        annotation: ast.expr,
        default_node: ast.expr | None,
        handler_dto_name: str | None = None,
    ) -> None:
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
            if handler_dto_name is not None and handler_dto_name in self._dto_classes:
                dto_info = self._dto_classes[handler_dto_name]
                if (
                    dto_info.model_name == inner
                    and dto_info.model_name in self._model_classes
                    and not dto_info.config.dynamic
                ):
                    inner = handler_dto_name
            replacement = repr(f"RequestBody[{inner}]")
        else:
            inner = original
            if (
                handler_dto_name is not None
                and handler_dto_name in self._dto_classes
                and isinstance(annotation, ast.Name)
            ):
                dto_info = self._dto_classes[handler_dto_name]
                if (
                    dto_info.model_name == annotation.id
                    and dto_info.model_name in self._model_classes
                    and not dto_info.config.dynamic
                ):
                    inner = handler_dto_name
            replacement = f"RequestBody[{inner}]"

        self._edits.append(_TextEdit(start=start, end=end, replacement=replacement))
        self._needed_vertebra_symbols.add("RequestBody")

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
        is_controller = any(
            self._is_bound_symbol(base, {"Controller"}, ("litestar", "litestar.controller")) for base in node.bases
        )
        if not is_controller:
            return

        handled_stmts: list[tuple[str, ast.stmt]] = []
        existing_mw_stmt: ast.stmt | None = None
        existing_mw_val: ast.expr | None = None
        existing_deps_stmt: ast.stmt | None = None
        existing_deps_val: ast.expr | None = None

        hooks: dict[str, str] = {}
        mw_items: list[str] = []
        dep_entries: list[str] = []

        for stmt in node.body:
            target_name: str | None = None
            val: ast.expr | None = None
            if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
                target_name = stmt.targets[0].id
                val = stmt.value
            elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                target_name = stmt.target.id
                val = stmt.value
            if target_name is None:
                continue

            if target_name == "middleware":
                existing_mw_stmt = stmt
                existing_mw_val = val
                continue
            if target_name == "dependencies":
                existing_deps_stmt = stmt
                existing_deps_val = val
                continue
            if target_name not in _CONTROLLER_HANDLED_ATTRS:
                continue

            handled_stmts.append((target_name, stmt))
            if target_name in _HOOK_KW_NAMES:
                if val is not None and not (isinstance(val, ast.Constant) and val.value is None):
                    hooks[target_name] = self._index.slice_node(val)
                    if target_name == "after_response":
                        self._emit_diag(
                            stmt,
                            code="VTB104",
                            severity="info",
                            message="Litestar `after_response` converted to Vertebra middleware (runs before socket flush rather than post-send).",
                            suggestion="Use `vertebra.framework.queues` for asynchronous post-response tasks when needed.",
                        )
            elif target_name == "dto":
                self._validate_dto_expr(stmt, is_return=False)
            elif target_name == "return_dto":
                item = self._handle_return_dto_expr(stmt)
                if item is not None:
                    mw_items.append(item)
            elif target_name == "request_class":
                entry = self._handle_request_class_expr(stmt)
                if entry is not None:
                    dep_entries.append(entry)
            elif target_name == "response_class":
                item = self._handle_response_class_expr(stmt)
                if item is not None:
                    mw_items.append(item)

        if hooks:
            hook_args = ", ".join(
                f"{name}={hooks[name]}"
                for name in ("before_request", "after_request", "after_response")
                if name in hooks
            )
            mw_items.append(f"_vtb_hooks_middleware({hook_args})")
            self._mark_hooks_middleware_needed()

        if not handled_stmts:
            return

        replaced_stmts: dict[int, str] = {}
        if mw_items:
            if existing_mw_stmt is not None and existing_mw_val is not None:
                self._append_controller_list_attr(existing_mw_val, mw_items)
            else:
                first_stmt = handled_stmts[0][1]
                indent = self._index.line_indent(first_stmt.lineno)
                replaced_stmts[id(first_stmt)] = f"{indent}middleware = [{', '.join(mw_items)}]\n"

        if dep_entries:
            if existing_deps_stmt is not None and existing_deps_val is not None:
                self._append_controller_dict_attr(existing_deps_val, dep_entries)
            else:
                target_stmt = next(
                    (stmt for _, stmt in handled_stmts if id(stmt) not in replaced_stmts),
                    None,
                )
                if target_stmt is not None:
                    indent = self._index.line_indent(target_stmt.lineno)
                    replaced_stmts[id(target_stmt)] = f"{indent}dependencies = {{{', '.join(dep_entries)}}}\n"
                else:
                    first_stmt = handled_stmts[0][1]
                    indent = self._index.line_indent(first_stmt.lineno)
                    replaced_stmts[id(first_stmt)] += f"{indent}dependencies = {{{', '.join(dep_entries)}}}\n"

        remaining_unreplaced = [stmt for _, stmt in handled_stmts if id(stmt) not in replaced_stmts]
        body_would_be_empty = len(handled_stmts) == len(node.body) and not replaced_stmts

        for idx, (_, stmt) in enumerate(handled_stmts):
            line_start = self._index.offset(stmt.lineno, 0)
            line_end = self._index.line_end_offset(stmt.end_lineno or stmt.lineno)
            if id(stmt) in replaced_stmts:
                self._edits.append(_TextEdit(start=line_start, end=line_end, replacement=replaced_stmts[id(stmt)]))
            elif body_would_be_empty and idx == len(handled_stmts) - 1 and remaining_unreplaced:
                indent = self._index.line_indent(stmt.lineno)
                self._edits.append(_TextEdit(start=line_start, end=line_end, replacement=f"{indent}pass\n"))
            else:
                self._edits.append(_TextEdit(start=line_start, end=line_end, replacement=""))

    def _append_controller_list_attr(self, val: ast.expr, items: list[str]) -> None:
        if isinstance(val, ast.List):
            start, end = self._index.span(val)
            close_pos = end - 1
            if not val.elts:
                self._edits.append(_TextEdit(start=start + 1, end=close_pos, replacement=", ".join(items)))
                return
            last_end = self._index.span(val.elts[-1])[1]
            self._edits.append(_TextEdit(start=last_end, end=close_pos, replacement=f", {', '.join(items)}"))
            return
        if isinstance(val, ast.Tuple):
            start, end = self._index.span(val)
            close_pos = end - 1
            if not val.elts:
                body = f"{items[0]}," if len(items) == 1 else ", ".join(items)
                self._edits.append(_TextEdit(start=start + 1, end=close_pos, replacement=body))
                return
            last_end = self._index.span(val.elts[-1])[1]
            self._edits.append(_TextEdit(start=last_end, end=close_pos, replacement=f", {', '.join(items)}"))
            return
        start, end = self._index.span(val)
        self._edits.append(
            _TextEdit(start=start, end=end, replacement=f"[*{self._index.slice_node(val)}, {', '.join(items)}]")
        )

    def _append_controller_dict_attr(self, val: ast.expr, entries: list[str]) -> None:
        if isinstance(val, ast.Dict):
            start, end = self._index.span(val)
            close_pos = end - 1
            if not val.values:
                self._edits.append(_TextEdit(start=start + 1, end=close_pos, replacement=", ".join(entries)))
                return
            last_end = self._index.span(val.values[-1])[1]
            self._edits.append(_TextEdit(start=last_end, end=close_pos, replacement=f", {', '.join(entries)}"))
            return
        start, end = self._index.span(val)
        self._edits.append(
            _TextEdit(start=start, end=end, replacement=f"{{**{self._index.slice_node(val)}, {', '.join(entries)}}}")
        )

    def _phase_rewrite_definitions(self) -> None:
        for cls_node in self._abstract_dto_classes.values():
            self._emit_diag(
                cls_node,
                code="VTB301",
                severity="warning",
                message=f"Custom `AbstractDTO` subclass `{cls_node.name}` cannot be statically projected.",
                suggestion="Replace custom encode/decode methods with `msgspec.Struct` models and `RequestBody[...]`.",
            )

        for dto_info in self._dto_classes.values():
            self._rewrite_dto_class(dto_info)

        for req_info in self._custom_request_classes.values():
            self._rewrite_custom_request_class(req_info)

        for resp_info in self._custom_response_classes.values():
            self._rewrite_custom_response_class(resp_info)

    def _rewrite_dto_class(self, info: _DTOClassInfo) -> None:
        indent = self._index.line_indent(info.node.lineno)
        cls_start, cls_end = self._index.span(info.node)
        model_info = self._model_classes.get(info.model_name) if info.model_name is not None else None

        if model_info is None or info.config.dynamic:
            self._external_dto_classes.add(info.name)
            self._needed_dto_spec = True
            self._needed_return_dto_middleware = True
            self._needed_msgspec_import = True
            self._needed_typing_any = True
            self._needed_vertebra_symbols.add("NextHandler")
            self._needed_native_symbols.update(("Request", "Response"))

            spec_args = [info.model_name or "object"]
            if info.config.exclude:
                spec_args.append(f"exclude=frozenset({set(info.config.exclude)!r})")
            if info.config.include:
                spec_args.append(f"include=frozenset({set(info.config.include)!r})")
            if info.config.rename_fields:
                spec_args.append(f"rename_fields={dict(info.config.rename_fields)!r}")
            if info.config.rename_strategy:
                spec_args.append(f"rename_strategy={info.config.rename_strategy!r}")
            if info.config.partial:
                spec_args.append("partial=True")
            if info.config.forbid_unknown_fields:
                spec_args.append("forbid_unknown_fields=True")

            self._edits.append(
                _TextEdit(
                    start=cls_start, end=cls_end, replacement=f"{info.name} = _VtbDtoSpec({', '.join(spec_args)})"
                )
            )
            return

        self._needed_msgspec_import = True
        struct_args = ["msgspec.Struct"]
        if info.config.rename_strategy is not None:
            struct_args.append(f"rename={info.config.rename_strategy!r}")
        if info.config.forbid_unknown_fields:
            struct_args.append("forbid_unknown_fields=True")

        header = f"class {info.name}({', '.join(struct_args)}):"
        body_indent = f"{indent}    "
        body_lines: list[str] = []

        if (
            info.node.body
            and isinstance(info.node.body[0], ast.Expr)
            and isinstance(info.node.body[0].value, ast.Constant)
            and isinstance(info.node.body[0].value.value, str)
        ):
            body_lines.append(f"{body_indent}{self._index.slice_node(info.node.body[0])}")

        include_set = set(info.config.include)
        exclude_set = set(info.config.exclude)
        rename_map = dict(info.config.rename_fields)

        for field in model_info.fields:
            if field.mark == "private":
                continue
            if include_set and field.name not in include_set:
                continue
            if field.name in exclude_set:
                continue
            rendered_field = _format_struct_field(
                field,
                rename_to=rename_map.get(field.name),
                partial=info.config.partial,
            )
            body_lines.append(f"{body_indent}{rendered_field}")

        if info.name in self._dto_data_dto_names and info.model_name is not None:
            self._needed_typing_any = True
            body_lines.extend(
                [
                    "",
                    f"{body_indent}def as_builtins(self) -> dict[str, Any]:",
                    f"{body_indent}    return msgspec.structs.asdict(self)",
                    "",
                    f"{body_indent}def create_instance(self, **kwargs: Any) -> {info.model_name}:",
                    f"{body_indent}    return {info.model_name}(**{{**msgspec.structs.asdict(self), **kwargs}})",
                    "",
                    f"{body_indent}def update_instance(self, instance: Any) -> Any:",
                    f"{body_indent}    for key, value in msgspec.structs.asdict(self).items():",
                    f"{body_indent}        setattr(instance, key, value)",
                    f"{body_indent}    return instance",
                ]
            )

        if not body_lines:
            body_lines.append(f"{body_indent}pass")

        self._edits.append(_TextEdit(start=cls_start, end=cls_end, replacement=f"{header}\n" + "\n".join(body_lines)))

    def _rewrite_custom_request_class(self, info: _CustomClassInfo) -> None:
        base_start, base_end = self._index.span(info.base_node)
        self._handled_name_nodes.add(id(info.base_node))
        self._edits.append(_TextEdit(start=base_start, end=base_end, replacement="_VtbRequestWrapper"))

        self._needed_request_wrapper = True
        self._needed_native_symbols.add("Request")
        self._needed_typing_any = True

        indent = self._index.line_indent(info.node.lineno)
        insert_pos = self._index.line_end_offset(info.node.end_lineno or info.node.lineno)
        provider_fn = (
            f"\n{indent}def _provide_{info.name}(request: Request) -> {info.name}:\n"
            f"{indent}    return {info.name}(request)\n"
        )
        self._edits.append(_TextEdit(start=insert_pos, end=insert_pos, replacement=provider_fn))

        if info.has_complex_overrides:
            self._emit_diag(
                info.node,
                code="VTB304",
                severity="warning",
                message=f"Custom `Request` subclass `{info.name}` overrides `__init__` or async methods; verify compatibility with `_VtbRequestWrapper`.",
                suggestion="Access native properties via `self._request` or inject dependencies via `Provider`.",
            )

    def _rewrite_custom_response_class(self, info: _CustomClassInfo) -> None:
        base_start, base_end = self._index.span(info.base_node)
        self._handled_name_nodes.add(id(info.base_node))
        self._edits.append(_TextEdit(start=base_start, end=base_end, replacement="_VtbResponseBase"))

        self._needed_response_base = True
        self._needed_native_symbols.add("Response")
        self._needed_plain_imports.add("contextvars")
        self._needed_msgspec_import = True
        self._needed_typing_any = True

        if info.has_complex_overrides:
            self._emit_diag(
                info.node,
                code="VTB304",
                severity="warning",
                message=f"Custom `Response` subclass `{info.name}` overrides `__init__` or custom methods; verify compatibility with `_VtbResponseBase`.",
                suggestion="Use `media_type`, `headers`, `status_code`, and `render(self, content)` on `_VtbResponseBase`.",
            )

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
        if self._needed_msgspec_import:
            self._needed_plain_imports.add("msgspec")

        pending_vertebra = {sym for sym in self._needed_vertebra_symbols if sym not in self._existing_vertebra_names}
        pending_native = {sym for sym in self._needed_native_symbols if sym not in self._existing_native_names}
        pending_typing = {"Any"} if self._needed_typing_any and "Any" not in self._existing_typing_names else set()
        pending_jinja = (
            {sym for sym in ("Environment", "FileSystemLoader") if sym not in self._existing_jinja_names}
            if self._needed_jinja_import
            else set()
        )
        pending_plain = sorted(mod for mod in self._needed_plain_imports if mod not in self._existing_plain_imports)

        merged_vertebra = False
        merged_native = False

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
                    if rule.module == _CONVERTED_IMPORT_SENTINEL:
                        continue
                    dest_name = rule.target_name or alias.name
                    grouped.setdefault(rule.module, []).append((dest_name, alias.asname))
                else:
                    kept_original.append((alias.name, alias.asname))

            if id(node) in self._top_level_imports:
                if pending_vertebra and not merged_vertebra and "vertebra" in grouped:
                    existing_in_group = {name for name, _ in grouped["vertebra"]}
                    for sym in sorted(pending_vertebra - existing_in_group):
                        grouped["vertebra"].append((sym, None))
                    merged_vertebra = True
                if pending_native and not merged_native and "vertebra._vertebra" in grouped:
                    existing_in_native = {name for name, _ in grouped["vertebra._vertebra"]}
                    for sym in sorted(pending_native - existing_in_native):
                        grouped["vertebra._vertebra"].append((sym, None))
                    merged_native = True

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
            if not new_lines:
                line_start = self._index.offset(node.lineno, 0)
                line_end = self._index.line_end_offset(node.end_lineno or node.lineno)
                if start - line_start == len(indent) and self._index.source[end:line_end].strip() == "":
                    self._edits.append(_TextEdit(start=line_start, end=line_end, replacement=""))
                    continue
            if replacement != original_text:
                self._edits.append(_TextEdit(start=start, end=end, replacement=replacement))

        extra_import_lines: list[str] = [f"import {mod}" for mod in pending_plain]

        if pending_typing:
            if self._existing_typing_import_node is not None:
                self._merge_into_existing_import(self._existing_typing_import_node, "typing", pending_typing)
            else:
                extra_import_lines.append(_format_import_from("typing", [(s, None) for s in pending_typing], ""))

        if pending_jinja:
            if self._existing_jinja_import_node is not None:
                self._merge_into_existing_import(self._existing_jinja_import_node, "jinja2", pending_jinja)
            else:
                extra_import_lines.append(_format_import_from("jinja2", [(s, None) for s in pending_jinja], ""))

        if pending_vertebra and not merged_vertebra:
            if self._existing_vertebra_import_node is not None:
                self._merge_into_existing_import(
                    self._existing_vertebra_import_node,
                    "vertebra",
                    pending_vertebra,
                )
            else:
                extra_import_lines.append(_format_import_from("vertebra", [(s, None) for s in pending_vertebra], ""))

        if pending_native and not merged_native:
            if self._existing_native_import_node is not None:
                self._merge_into_existing_import(
                    self._existing_native_import_node,
                    "vertebra._vertebra",
                    pending_native,
                )
            else:
                extra_import_lines.append(
                    _format_import_from("vertebra._vertebra", [(s, None) for s in pending_native], "")
                )

        if extra_import_lines:
            insert_at = _find_import_insertion_offset(self._tree, self._index)
            self._edits.append(
                _TextEdit(start=insert_at, end=insert_at, replacement="\n".join(extra_import_lines) + "\n")
            )

    def _merge_into_existing_import(self, node: ast.ImportFrom, module: str, symbols: set[str]) -> None:
        aliases = [(alias.name, alias.asname) for alias in node.names]
        existing = {alias.name for alias in node.names if alias.asname is None}
        aliases.extend((sym, None) for sym in sorted(symbols - existing))
        indent = self._index.line_indent(node.lineno)
        replacement = _format_import_from(module, aliases, indent, include_first_indent=False)
        start, end = self._index.span(node)
        self._edits.append(_TextEdit(start=start, end=end, replacement=replacement))

    def _phase_emit_helpers(self) -> None:
        helper_blocks: list[str] = []
        if self._needed_hooks_middleware:
            helper_blocks.append(_HELPER_HOOKS_MIDDLEWARE)
        if self._needed_dto_spec or self._needed_return_dto_middleware:
            helper_blocks.append(_HELPER_DTO_SPEC)
        if self._needed_return_dto_middleware:
            helper_blocks.append(_HELPER_RETURN_DTO_MIDDLEWARE)
        if self._needed_request_wrapper:
            helper_blocks.append(_HELPER_REQUEST_WRAPPER)
        if self._needed_response_base:
            helper_blocks.append(_HELPER_RESPONSE_BASE)
        if self._needed_response_class_middleware:
            helper_blocks.append(_HELPER_RESPONSE_CLASS_MIDDLEWARE)
        if self._needed_configure_templates or self._needed_render_template:
            helper_blocks.append(_HELPER_TEMPLATE_ENV)
        if self._needed_configure_templates:
            helper_blocks.append(_HELPER_CONFIGURE_TEMPLATES)
        if self._needed_render_template:
            helper_blocks.append(_HELPER_RENDER_TEMPLATE)

        if not helper_blocks:
            return

        insert_at = _find_helpers_insertion_offset(self._tree, self._index)
        after = self._index.source[insert_at:]
        prefix = "\n" if insert_at > 0 and not after.startswith("\n") else ""
        suffix = "\n\n" if not after.startswith("\n\n") else ""
        if after.startswith("\n") and not after.startswith("\n\n"):
            suffix = "\n"
        rendered = prefix + "\n\n\n".join(helper_blocks) + suffix
        self._edits.append(_TextEdit(start=insert_at, end=insert_at, replacement=rendered))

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
