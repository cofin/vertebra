"""Source-span-preserving AST codemod engine for migrating Litestar applications to Vertebra."""

from __future__ import annotations

import ast
import difflib
import fnmatch
import os
import tempfile
import tokenize
from collections.abc import Sequence
from pathlib import Path
from typing import Final, Literal

import msgspec

__all__ = (
    "DEFAULT_EXCLUDED_DIRS",
    "ConversionDiagnostic",
    "ConversionMode",
    "ConversionReport",
    "DiagnosticSeverity",
    "FileConversionResult",
    "convert_path",
    "convert_source",
)

type DiagnosticSeverity = Literal["info", "warning", "unconvertible"]
type ConversionMode = Literal["dry-run", "in-place", "output"]

DEFAULT_EXCLUDED_DIRS: Final[frozenset[str]] = frozenset(
    {
        ".git",
        ".mypy_cache",
        ".ruff_cache",
        ".venv",
        "__pycache__",
        "build",
        "dist",
        "node_modules",
        "venv",
    }
)


class ConversionDiagnostic(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Actionable diagnostic emitted while converting a Litestar source file."""

    path: str
    """Source file path associated with the diagnostic."""
    line: int
    """One-based source line number where the diagnostic was detected."""
    column: int
    """Zero-based column offset where the diagnostic was detected."""
    code: str
    """Stable diagnostic identifier such as ``VTB101``, ``VTB203``, or ``VTB301``."""
    severity: DiagnosticSeverity
    """Severity level (``info``, ``warning``, or ``unconvertible``)."""
    message: str
    """Human-readable explanation of the behavioral difference or unsupported construct."""
    suggestion: str | None = None
    """Optional concrete migration action recommended to resolve the diagnostic."""


class FileConversionResult(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Per-file outcome returned by the Litestar-to-Vertebra AST codemod engine."""

    path: str
    """Original source file path."""
    output_path: str | None = None
    """Destination path written when running in ``in-place`` or ``output`` mode."""
    changed: bool = False
    """Whether the converted source differs from the original source."""
    written: bool = False
    """Whether converted output was written to disk."""
    transforms_applied: int = 0
    """Number of source-preserving edits applied to this file."""
    diff: str = ""
    """Unified diff between original and converted source when requested."""
    diagnostics: tuple[ConversionDiagnostic, ...] = ()
    """Deterministically ordered diagnostics emitted for this file."""


class ConversionReport(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Aggregate report produced across one file or a directory tree."""

    target: str
    """Target file or directory path passed to ``convert_path``."""
    mode: ConversionMode
    """Execution mode used (``dry-run``, ``in-place``, or ``output``)."""
    files_scanned: int = 0
    """Total number of Python source files inspected."""
    files_changed: int = 0
    """Number of files whose transformed source differed from input."""
    files_written: int = 0
    """Number of files written to disk."""
    transforms_applied: int = 0
    """Total number of edits applied across all scanned files."""
    info_count: int = 0
    """Total number of ``info`` diagnostics across all scanned files."""
    warning_count: int = 0
    """Total number of ``warning`` diagnostics across all scanned files."""
    unconvertible_count: int = 0
    """Total number of ``unconvertible`` diagnostics across all scanned files."""
    files: tuple[FileConversionResult, ...] = ()
    """Per-file conversion results in deterministic path order."""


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


def convert_path(
    target: Path,
    *,
    mode: ConversionMode = "dry-run",
    output_dir: Path | None = None,
    include_diff: bool = False,
    exclude: Sequence[str] = (),
) -> ConversionReport:
    """Convert a single Python file or recursively convert a directory of Litestar modules."""
    if mode not in ("dry-run", "in-place", "output"):
        msg = f"Unsupported conversion mode: {mode!r}"
        raise ValueError(msg)
    if mode == "output" and output_dir is None:
        msg = "output_dir is required when mode='output'"
        raise ValueError(msg)
    if not target.exists():
        msg = f"Conversion target does not exist: {target}"
        raise FileNotFoundError(msg)

    exclude_patterns = tuple(exclude)
    file_paths = _collect_python_files(target, exclude_patterns)
    results: list[FileConversionResult] = []

    staged: list[tuple[Path, str, str, FileConversionResult]] = []
    for file_path in file_paths:
        with file_path.open("rb") as raw_fh:
            encoding, _ = tokenize.detect_encoding(raw_fh.readline)
        source = file_path.read_text(encoding=encoding)
        display_path = str(file_path)
        new_source, base_result = convert_source(source, path=display_path, include_diff=include_diff)
        staged.append((file_path, encoding, new_source, base_result))

    for file_path, encoding, new_source, base_result in staged:
        written = False
        resolved_output: str | None = None

        if mode == "in-place" and base_result.changed:
            _write_text_atomic(file_path, new_source, encoding=encoding)
            written = True
            resolved_output = str(file_path)
        elif mode == "output" and output_dir is not None:
            dest = _resolve_output_destination(target, file_path, output_dir)
            dest.parent.mkdir(parents=True, exist_ok=True)
            _write_text_atomic(dest, new_source, encoding=encoding)
            written = True
            resolved_output = str(dest)

        if written or resolved_output is not None:
            results.append(
                FileConversionResult(
                    path=base_result.path,
                    output_path=resolved_output,
                    changed=base_result.changed,
                    written=written,
                    transforms_applied=base_result.transforms_applied,
                    diff=base_result.diff,
                    diagnostics=base_result.diagnostics,
                )
            )
        else:
            results.append(base_result)

    return _summarize_report(target=target, mode=mode, results=results)


def _write_text_atomic(path: Path, content: str, *, encoding: str) -> None:
    """Write ``content`` to a sibling temporary file and replace ``path`` atomically."""
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding=encoding) as handle:
            handle.write(content)
        os.replace(tmp_path, path)
    except BaseException:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


class _TextEdit(msgspec.Struct, frozen=True, gc=False):
    """Single character-offset replacement span applied bottom-to-top."""

    start: int
    """Inclusive start character offset in the original source string."""
    end: int
    """Exclusive end character offset in the original source string."""
    replacement: str
    """Replacement text spliced into ``source[start:end]``."""


class _ImportRule(msgspec.Struct, frozen=True, gc=False):
    """Target Vertebra module and optional renamed symbol for a Litestar import."""

    module: str
    """Destination Vertebra module path."""
    target_name: str | None = None
    """Replacement symbol name, or ``None`` when the symbol name is preserved."""


class _DiagSpec(msgspec.Struct, frozen=True, gc=False):
    """Static diagnostic specification for an import, keyword argument, or construct."""

    code: str
    """Stable diagnostic identifier."""
    severity: DiagnosticSeverity
    """Severity level."""
    message: str
    """Diagnostic explanation."""
    suggestion: str | None = None
    """Optional remediation suggestion."""


class _ImportBinding(msgspec.Struct, frozen=True, gc=False):
    """Tracked local name imported from a Litestar or ecosystem module."""

    local_name: str
    """Local identifier bound in the module namespace."""
    source_module: str
    """Original module path from the import statement."""
    original_name: str
    """Imported attribute name before any ``as`` alias."""
    aliased: bool
    """Whether an explicit ``as`` alias was used."""
    target_module: str | None = None
    """Mapped Vertebra module, or ``None`` when not rewritten."""
    target_name: str | None = None
    """Mapped Vertebra symbol name when renamed."""


class _SourceIndex:
    """UTF-8 byte-column to Python character-offset mapper for a source string."""

    __slots__ = ("_line_bytes", "_line_starts", "_lines", "_source")

    def __init__(self, source: str) -> None:
        self._source = source
        self._lines = source.splitlines(keepends=True)
        self._line_bytes = [line.encode("utf-8") for line in self._lines]
        starts: list[int] = []
        cursor = 0
        for line in self._lines:
            starts.append(cursor)
            cursor += len(line)
        self._line_starts = starts

    @property
    def source(self) -> str:
        """Return the original source string."""
        return self._source

    def offset(self, lineno: int, col_offset: int) -> int:
        """Convert a 1-based line number and UTF-8 byte column offset to a character index."""
        if not self._lines:
            return 0
        line_idx = lineno - 1
        if line_idx >= len(self._lines):
            return len(self._source)
        prefix = self._line_bytes[line_idx][:col_offset].decode("utf-8")
        return self._line_starts[line_idx] + len(prefix)

    def span(self, node: ast.AST) -> tuple[int, int]:
        """Return the ``(start, end)`` character offsets for an AST node with location metadata."""
        lineno = getattr(node, "lineno", None)
        col_offset = getattr(node, "col_offset", None)
        end_lineno = getattr(node, "end_lineno", None)
        end_col_offset = getattr(node, "end_col_offset", None)
        if lineno is None or col_offset is None or end_lineno is None or end_col_offset is None:
            msg = f"AST node {type(node).__name__} lacks source span metadata"
            raise ValueError(msg)
        return self.offset(lineno, col_offset), self.offset(end_lineno, end_col_offset)

    def slice_node(self, node: ast.AST) -> str:
        """Return the exact original source slice covered by ``node``."""
        start, end = self.span(node)
        return self._source[start:end]

    def line_indent(self, lineno: int) -> str:
        """Return the leading horizontal whitespace on the given 1-based line."""
        if not self._lines or lineno < 1 or lineno > len(self._lines):
            return ""
        line = self._lines[lineno - 1]
        stripped = line.lstrip(" \t")
        return line[: len(line) - len(stripped)]

    def line_end_offset(self, lineno: int) -> int:
        """Return the character offset immediately after line ``lineno`` (including its newline)."""
        if not self._lines:
            return 0
        line_idx = min(max(lineno - 1, 0), len(self._lines) - 1)
        return self._line_starts[line_idx] + len(self._lines[line_idx])


_VERTEBRA_CORE_SYMBOLS: Final[frozenset[str]] = frozenset(
    {
        "Controller",
        "Router",
        "State",
        "delete",
        "get",
        "head",
        "options",
        "patch",
        "post",
        "put",
        "route",
    }
)

_VERTEBRA_EXCEPTION_SYMBOLS: Final[frozenset[str]] = frozenset(
    {
        "BadGatewayException",
        "BadRequestException",
        "ClientException",
        "ConflictException",
        "GatewayTimeoutException",
        "GoneException",
        "HTTPException",
        "InternalServerException",
        "LengthRequiredException",
        "MethodNotAllowedException",
        "NoRouteMatchFoundException",
        "NotAcceptableException",
        "NotAuthorizedException",
        "NotFoundException",
        "NotImplementedException",
        "PayloadTooLargeException",
        "PermissionDeniedException",
        "PreconditionFailedException",
        "ServerException",
        "ServiceUnavailableException",
        "TooManyRequestsException",
        "UnprocessableEntityException",
        "UnsupportedMediaTypeException",
        "ValidationException",
        "WebSocketDisconnect",
        "WebSocketException",
    }
)

_VERTEBRA_CONFIG_SYMBOLS: Final[frozenset[str]] = frozenset(
    {
        "AllowedHostsConfig",
        "CORSConfig",
        "CompressionConfig",
        "ProblemDetailsConfig",
        "ProblemDetailsException",
        "ProblemDetailsPlugin",
        "ServerSideSessionConfig",
    }
)

_VERTEBRA_TESTING_SYMBOLS: Final[frozenset[str]] = frozenset(
    {
        "AsyncTestClient",
        "TestClient",
        "create_async_test_client",
        "create_test_client",
    }
)

_ECOSYSTEM_PACKAGE_MAP: Final[dict[str, str]] = {
    "litestar_autowire": "vertebra.framework.autowire",
    "litestar_email": "vertebra.framework.email",
    "litestar_htmx": "vertebra.framework.htmx",
    "litestar_mcp": "vertebra.agent.mcp",
    "litestar_queues": "vertebra.framework.queues",
    "litestar_security": "vertebra.framework.security",
    "litestar_vite": "vertebra.framework.vite",
}

_PARAM_LOCATION_TO_CLASS: Final[dict[str, str]] = {
    "cookie": "CookieParameter",
    "header": "HeaderParameter",
    "path": "PathParameter",
    "query": "QueryParameter",
}

_ROUTE_DECORATOR_NAMES: Final[frozenset[str]] = frozenset(
    {"delete", "get", "head", "options", "patch", "post", "put", "route"}
)

_BODY_ROUTE_DECORATOR_NAMES: Final[frozenset[str]] = frozenset({"patch", "post", "put"})

_NON_BODY_TYPE_NAMES: Final[frozenset[str]] = frozenset(
    {
        "JSONBody",
        "MsgPackBody",
        "MultipartBody",
        "RawBody",
        "Request",
        "RequestBody",
        "State",
        "URLEncodedBody",
        "UploadFile",
    }
)

_NON_BODY_MARKER_NAMES: Final[frozenset[str]] = frozenset(
    {
        "Body",
        "BodyKwarg",
        "CookieParameter",
        "Dependency",
        "FromCookie",
        "FromHeader",
        "FromPath",
        "FromQuery",
        "HeaderParameter",
        "NamedDependency",
        "Parameter",
        "PathParameter",
        "QueryParameter",
        "TypeDependency",
    }
)

_RESERVED_PARAM_SUGGESTIONS: Final[dict[str, str]] = {
    "body": "Annotate as `body: RawBody` or `body: RequestBody[...]` imported from `vertebra`.",
    "cookies": "Read cookies via `request: Request` (`request.cookies`) or `CookieParameter(...)`.",
    "headers": "Read headers via `request: Request` (`request.headers`) or `HeaderParameter(...)`.",
    "query": "Read query parameters via `request: Request` (`request.query_params`) or `QueryParameter(...)`.",
    "request": "Annotate explicitly as `request: Request` imported from `vertebra._vertebra`.",
    "state": "Annotate explicitly as `state: State` imported from `vertebra`.",
}

_DICT_ATTRS: Final[frozenset[str]] = frozenset(dir(dict))

_KW_DIAGNOSTICS: Final[dict[str, _DiagSpec]] = {
    "after_request": _DiagSpec(
        code="VTB206",
        severity="warning",
        message="Litestar `after_request=` hook is not supported directly on Vertebra apps or handlers.",
        suggestion="Convert request/response hooks into Vertebra middleware (`MiddlewareProtocol`).",
    ),
    "after_response": _DiagSpec(
        code="VTB206",
        severity="warning",
        message="Litestar `after_response=` hook is not supported directly on Vertebra apps or handlers.",
        suggestion="Use Vertebra middleware or background queue tasks (`vertebra.framework.queues`).",
    ),
    "before_request": _DiagSpec(
        code="VTB206",
        severity="warning",
        message="Litestar `before_request=` hook is not supported directly on Vertebra apps or handlers.",
        suggestion="Convert request hooks into Vertebra middleware (`MiddlewareProtocol`).",
    ),
    "dto": _DiagSpec(
        code="VTB301",
        severity="unconvertible",
        message="Litestar `dto=` is not supported in Vertebra.",
        suggestion="Model request payloads directly with `msgspec.Struct` and `RequestBody[...]`.",
    ),
    "lifespan": _DiagSpec(
        code="VTB203",
        severity="warning",
        message="Litestar `lifespan=` context manager list requires review in Vertebra.",
        suggestion="Migrate lifespan startup/teardown logic to `on_startup=[...]` and `on_shutdown=[...]` hooks.",
    ),
    "logging_config": _DiagSpec(
        code="VTB205",
        severity="warning",
        message="Litestar `logging_config=` kwarg requires manual wiring in Vertebra.",
        suggestion="Configure `LoggingConfig` from `vertebra.telemetry.logger` or `[tool.vertebra.logging]`.",
    ),
    "request_class": _DiagSpec(
        code="VTB304",
        severity="unconvertible",
        message="Custom `request_class=` is not supported in Vertebra.",
        suggestion="Use Vertebra's native `Request` (`vertebra._vertebra.Request`) and DI providers instead.",
    ),
    "response_cache_config": _DiagSpec(
        code="VTB303",
        severity="unconvertible",
        message="Litestar `response_cache_config=` is not supported in Vertebra.",
        suggestion="Implement caching with `vertebra.framework.stores` (`MemoryStore`, `RedisStore`, or `ValkeyStore`).",
    ),
    "response_class": _DiagSpec(
        code="VTB304",
        severity="unconvertible",
        message="Custom `response_class=` is not supported in Vertebra.",
        suggestion="Use Vertebra's native `Response` (`vertebra._vertebra.Response`).",
    ),
    "return_dto": _DiagSpec(
        code="VTB301",
        severity="unconvertible",
        message="Litestar `return_dto=` is not supported in Vertebra.",
        suggestion="Return a dedicated `msgspec.Struct` response model instead of a Litestar DTO.",
    ),
    "static_files_config": _DiagSpec(
        code="VTB204",
        severity="warning",
        message="Litestar `static_files_config=` requires manual migration in Vertebra.",
        suggestion="Serve static assets via Vertebra static mounts or `VitePlugin` (`vertebra.framework.vite`).",
    ),
    "template_config": _DiagSpec(
        code="VTB302",
        severity="unconvertible",
        message="Litestar `template_config=` is not supported in Vertebra.",
        suggestion="Render templates directly or migrate to Vertebra Inertia/Vite/HTMX responses.",
    ),
}

_CONTROLLER_ATTR_DIAGNOSTICS: Final[frozenset[str]] = frozenset(
    {
        "after_request",
        "after_response",
        "before_request",
        "dto",
        "request_class",
        "response_class",
        "return_dto",
    }
)

_UNCONVERTIBLE_MODULE_PREFIXES: Final[tuple[tuple[str, _DiagSpec], ...]] = (
    (
        "litestar.dto",
        _DiagSpec(
            code="VTB301",
            severity="unconvertible",
            message="Litestar DTO modules (`litestar.dto`) cannot be converted automatically.",
            suggestion="Replace Litestar DTOs with explicit `msgspec.Struct` input/output models.",
        ),
    ),
    (
        "litestar.template",
        _DiagSpec(
            code="VTB302",
            severity="unconvertible",
            message="Litestar template engines (`litestar.template`) cannot be converted automatically.",
            suggestion="Render templates directly with Jinja2/Mako or migrate to Vertebra Inertia/HTMX.",
        ),
    ),
    (
        "litestar.contrib.jinja",
        _DiagSpec(
            code="VTB302",
            severity="unconvertible",
            message="Litestar template engines (`litestar.contrib.jinja`) cannot be converted automatically.",
            suggestion="Render templates directly or migrate to Vertebra Inertia/HTMX.",
        ),
    ),
    (
        "litestar.contrib.mako",
        _DiagSpec(
            code="VTB302",
            severity="unconvertible",
            message="Litestar template engines (`litestar.contrib.mako`) cannot be converted automatically.",
            suggestion="Render templates directly or migrate to Vertebra Inertia/HTMX.",
        ),
    ),
    (
        "litestar.contrib.minijinja",
        _DiagSpec(
            code="VTB302",
            severity="unconvertible",
            message="Litestar template engines (`litestar.contrib.minijinja`) cannot be converted automatically.",
            suggestion="Render templates directly or migrate to Vertebra Inertia/HTMX.",
        ),
    ),
    (
        "litestar.config.response_cache",
        _DiagSpec(
            code="VTB303",
            severity="unconvertible",
            message="Litestar response cache configuration (`litestar.config.response_cache`) cannot be converted automatically.",
            suggestion="Use `vertebra.framework.stores` (`MemoryStore`, `RedisStore`, or `ValkeyStore`).",
        ),
    ),
    (
        "litestar.handlers.websocket_handlers",
        _DiagSpec(
            code="VTB306",
            severity="unconvertible",
            message="Litestar WebSocket handlers (`litestar.handlers.websocket_handlers`) cannot be converted automatically.",
            suggestion="Migrate to Vertebra realtime WebSocket or Channels handlers.",
        ),
    ),
    (
        "litestar.security.jwt",
        _DiagSpec(
            code="VTB307",
            severity="unconvertible",
            message="Litestar JWT security (`litestar.security.jwt`) cannot be converted automatically.",
            suggestion="Migrate to `vertebra.framework.security` (`SecurityPlugin` and JWT authentication policies).",
        ),
    ),
    (
        "litestar.background_tasks",
        _DiagSpec(
            code="VTB309",
            severity="unconvertible",
            message="Litestar background tasks (`litestar.background_tasks`) cannot be converted automatically.",
            suggestion="Use `vertebra.framework.queues` (`QueuePlugin`, `QueuedBackgroundTask`) or `asyncio.create_task`.",
        ),
    ),
)

_WARNING_MODULE_PREFIXES: Final[tuple[tuple[str, _DiagSpec], ...]] = (
    (
        "litestar.status_codes",
        _DiagSpec(
            code="VTB209",
            severity="warning",
            message="Litestar `litestar.status_codes` constants require manual migration.",
            suggestion="Replace `litestar.status_codes` constants with `http.HTTPStatus` or integer status codes.",
        ),
    ),
    (
        "litestar.static_files",
        _DiagSpec(
            code="VTB204",
            severity="warning",
            message="Litestar static file helpers (`litestar.static_files`) require manual migration.",
            suggestion="Configure static file serving via Vertebra static mounts or `VitePlugin`.",
        ),
    ),
    (
        "litestar.config.static_files",
        _DiagSpec(
            code="VTB204",
            severity="warning",
            message="Litestar `StaticFilesConfig` requires manual migration.",
            suggestion="Configure static file serving via Vertebra static mounts or `VitePlugin`.",
        ),
    ),
    (
        "litestar.channels.backends",
        _DiagSpec(
            code="VTB211",
            severity="warning",
            message="Litestar channel backends (`MemoryChannelsBackend`/`RedisChannelsBackend`) require manual migration.",
            suggestion="Use `ChannelsBackend.from_url(...)` or `create_channels_backend(...)` from `vertebra.framework.channels`.",
        ),
    ),
)

_SPECIAL_RESPONSE_SYMBOLS: Final[frozenset[str]] = frozenset({"File", "Redirect", "Stream", "Template"})

_WEBSOCKET_SYMBOLS: Final[frozenset[str]] = frozenset({"WebsocketListener", "websocket", "websocket_listener"})

_MIDDLEWARE_UNCONVERTIBLE_SYMBOLS: Final[frozenset[str]] = frozenset({"AbstractMiddleware", "DefineMiddleware"})

_JWT_UNCONVERTIBLE_SYMBOLS: Final[frozenset[str]] = frozenset({"JWTAuth", "JWTCookieAuth", "OAuth2PasswordBearerAuth"})

_CHANNEL_BACKEND_SYMBOLS: Final[frozenset[str]] = frozenset({"MemoryChannelsBackend", "RedisChannelsBackend"})

_ALCHEMY_PLUGIN_SYMBOLS: Final[frozenset[str]] = frozenset({"SQLAlchemyInitPlugin", "SQLAlchemyPlugin"})


class _LitestarConverter:
    """Two-phase AST analyzer and source-span editor for a single Litestar Python module."""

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


class _StateAttributeVisitor(ast.NodeVisitor):
    """Find non-dict attribute accesses on ``State``-annotated parameters within a function body."""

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

    def __init__(self, rename_map: dict[str, str], handled_nodes: set[int]) -> None:
        self._rename_map = rename_map
        self._handled_nodes = handled_nodes
        self._shadowed: list[set[str]] = []
        self.name_edits: list[tuple[ast.Name, str]] = []
        self.string_annotation_edits: list[tuple[ast.Constant, str]] = []

    def _is_shadowed(self, name: str) -> bool:
        return any(name in scope for scope in self._shadowed)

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


def _is_tracked_source_module(module: str) -> bool:
    if module == "litestar" or module.startswith("litestar."):
        return True
    if module == "advanced_alchemy.extensions.litestar" or module.startswith("advanced_alchemy.extensions.litestar."):
        return True
    root = module.split(".")[0]
    return root in _ECOSYSTEM_PACKAGE_MAP


def _match_module_diagnostic(module: str) -> _DiagSpec | None:
    for prefix, spec in _UNCONVERTIBLE_MODULE_PREFIXES:
        if module == prefix or module.startswith(f"{prefix}."):
            return spec
    for prefix, spec in _WARNING_MODULE_PREFIXES:
        if module == prefix or module.startswith(f"{prefix}."):
            return spec
    return None


def _classify_import_symbol(module: str, name: str) -> tuple[_ImportRule | None, _DiagSpec | None]:
    root = module.split(".")[0]
    if root in _ECOSYSTEM_PACKAGE_MAP:
        if module == "litestar_vite.inertia" or module.startswith("litestar_vite.inertia."):
            return _ImportRule(module="vertebra.framework.inertia"), None
        return _ImportRule(module=_ECOSYSTEM_PACKAGE_MAP[root]), None

    if module == "advanced_alchemy.extensions.litestar" or module.startswith("advanced_alchemy.extensions.litestar."):
        if name in _ALCHEMY_PLUGIN_SYMBOLS:
            return _ImportRule(module="vertebra.extensions.alchemy", target_name="AlchemyPlugin"), None
        return None, None

    if (module == "litestar.testing" or module.startswith("litestar.testing.")) and name in _VERTEBRA_TESTING_SYMBOLS:
        if name == "TestClient":
            return _ImportRule(module="vertebra.testing", target_name="SyncTestClient"), None
        return _ImportRule(module="vertebra.testing"), None

    if module == "litestar.channels" or module.startswith("litestar.channels."):
        if name == "ChannelsPlugin":
            return _ImportRule(module="vertebra.framework.channels"), None
        if name in _CHANNEL_BACKEND_SYMBOLS or module.startswith("litestar.channels.backends"):
            return None, _DiagSpec(
                code="VTB211",
                severity="warning",
                message=f"Litestar channel backend `{name}` requires manual migration.",
                suggestion="Use `ChannelsBackend.from_url(...)` or `create_channels_backend(...)` from `vertebra.framework.channels`.",
            )

    module_diag = _match_module_diagnostic(module)
    if module_diag is not None:
        return None, module_diag

    if name in _WEBSOCKET_SYMBOLS:
        return None, _DiagSpec(
            code="VTB306",
            severity="unconvertible",
            message=f"Litestar WebSocket symbol `{name}` cannot be converted automatically.",
            suggestion="Migrate to Vertebra realtime WebSocket or Channels handlers.",
        )

    if name in _MIDDLEWARE_UNCONVERTIBLE_SYMBOLS:
        return None, _DiagSpec(
            code="VTB305",
            severity="unconvertible",
            message=f"Litestar middleware construct `{name}` cannot be converted automatically.",
            suggestion="Implement Vertebra `MiddlewareProtocol` / `MiddlewareCallable` from `vertebra`.",
        )

    if name in _JWT_UNCONVERTIBLE_SYMBOLS:
        return None, _DiagSpec(
            code="VTB307",
            severity="unconvertible",
            message=f"Litestar security class `{name}` cannot be converted automatically.",
            suggestion="Migrate to `vertebra.framework.security` (`SecurityPlugin` and authentication policies).",
        )

    if name == "UploadFile":
        return None, _DiagSpec(
            code="VTB308",
            severity="unconvertible",
            message="Litestar `UploadFile` cannot be converted automatically.",
            suggestion="Use `MultipartBody` or `await request.form()` in Vertebra.",
        )

    if name in ("BackgroundTask", "BackgroundTasks"):
        return None, _DiagSpec(
            code="VTB309",
            severity="unconvertible",
            message=f"Litestar `{name}` cannot be converted automatically.",
            suggestion="Use `vertebra.framework.queues` (`QueuePlugin`, `QueuedBackgroundTask`) or `asyncio.create_task`.",
        )

    if name == "create_static_files_router" or name == "StaticFilesConfig":
        return None, _DiagSpec(
            code="VTB204",
            severity="warning",
            message=f"Litestar `{name}` requires manual migration.",
            suggestion="Serve static files via Vertebra static mounts or `VitePlugin` (`vertebra.framework.vite`).",
        )

    if (module == "litestar.response" or module.startswith("litestar.response.")) and name in _SPECIAL_RESPONSE_SYMBOLS:
        return None, _DiagSpec(
            code="VTB210",
            severity="warning",
            message=f"Litestar response class `litestar.response.{name}` requires manual migration.",
            suggestion="Use `Response` from `vertebra._vertebra` or Vertebra's HTMX/Inertia/streaming helpers.",
        )

    return _classify_convertible_litestar_symbol(module, name)


def _classify_convertible_litestar_symbol(module: str, name: str) -> tuple[_ImportRule | None, _DiagSpec | None]:
    if name == "Litestar" and module in ("litestar", "litestar.app"):
        return _ImportRule(module="vertebra", target_name="Vertebra"), None

    if name in _VERTEBRA_CORE_SYMBOLS and (
        module
        in (
            "litestar",
            "litestar.router",
            "litestar.controller",
            "litestar.datastructures",
            "litestar.datastructures.state",
        )
        or module.startswith("litestar.handlers")
    ):
        return _ImportRule(module="vertebra"), None

    if name in ("Request", "Response") and (
        module
        in (
            "litestar",
            "litestar.connection",
            "litestar.connection.request",
            "litestar.response",
            "litestar.response.base",
        )
    ):
        return _ImportRule(module="vertebra._vertebra"), None

    if name == "Provide" and module in ("litestar.di", "litestar"):
        return _ImportRule(module="vertebra", target_name="Provider"), None

    if name in ("Body", "Dependency") and module in ("litestar.params", "litestar"):
        return _ImportRule(module="vertebra"), None

    if name == "ImproperlyConfiguredException" and module in (
        "litestar.exceptions",
        "litestar.exceptions.base_exceptions",
        "litestar",
    ):
        return _ImportRule(module="vertebra.typing", target_name="ImproperConfigurationError"), None

    if name in _VERTEBRA_EXCEPTION_SYMBOLS and (
        module in ("litestar.exceptions", "litestar") or module.startswith("litestar.exceptions.")
    ):
        return _ImportRule(module="vertebra"), None

    if name == "ServerSideSessionConfig" and (
        module in ("litestar", "litestar.middleware.session", "litestar.middleware.session.server_side")
    ):
        return _ImportRule(module="vertebra"), _DiagSpec(
            code="VTB103",
            severity="info",
            message="`ServerSideSessionConfig` requires registering `SessionPlugin(config)` in Vertebra.",
            suggestion="Import `SessionPlugin` from `vertebra` and add `SessionPlugin(config)` to `Vertebra(plugins=[...])`.",
        )

    if name in _VERTEBRA_CONFIG_SYMBOLS:
        return _ImportRule(module="vertebra"), None

    if name == "OpenAPIConfig" and module in ("litestar.openapi", "litestar.openapi.config", "litestar"):
        return _ImportRule(module="vertebra.framework.openapi"), None

    if name == "LoggingConfig" and module in ("litestar.logging", "litestar.logging.config", "litestar"):
        return _ImportRule(module="vertebra.telemetry.logger"), None

    if name == "LoggingMiddlewareConfig" and module in (
        "litestar.middleware.logging",
        "litestar.middleware",
        "litestar",
    ):
        return _ImportRule(module="vertebra", target_name="RequestLoggingConfig"), None

    if name in ("MemoryStore", "RedisStore") and (
        module in ("litestar.stores", "litestar.stores.memory", "litestar.stores.redis")
    ):
        return _ImportRule(module="vertebra.framework.stores"), None

    return None, _DiagSpec(
        code="VTB212",
        severity="warning",
        message=f"Symbol `{name}` imported from `{module}` has no automatic Vertebra mapping and was left unchanged.",
        suggestion="Review the Vertebra migration guide and replace this import manually.",
    )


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
    if not edits:
        return source, 0

    deduped = sorted(set(edits), key=lambda edit: (edit.start, -edit.end))
    accepted: list[_TextEdit] = []
    for edit in deduped:
        if accepted and edit.start < accepted[-1].end:
            continue
        accepted.append(edit)

    updated = source
    applied = 0
    for edit in sorted(accepted, key=lambda item: (item.start, item.end), reverse=True):
        if updated[edit.start : edit.end] == edit.replacement:
            continue
        updated = updated[: edit.start] + edit.replacement + updated[edit.end :]
        applied += 1
    return updated, applied


def _build_diff(original: str, updated: str, path: str) -> str:
    return "".join(
        difflib.unified_diff(
            original.splitlines(keepends=True),
            updated.splitlines(keepends=True),
            fromfile=f"a/{path}",
            tofile=f"b/{path}",
        )
    )


def _matches_exclude(rel_posix: str, name: str, parts: tuple[str, ...], patterns: tuple[str, ...]) -> bool:
    for pattern in patterns:
        if fnmatch.fnmatch(rel_posix, pattern) or fnmatch.fnmatch(name, pattern):
            return True
        if any(fnmatch.fnmatch(part, pattern) for part in parts):
            return True
        if pattern.startswith("**/") and fnmatch.fnmatch(rel_posix, pattern[3:]):
            return True
    return False


def _collect_python_files(target: Path, exclude_patterns: tuple[str, ...]) -> list[Path]:
    if target.is_file():
        if exclude_patterns and _matches_exclude(target.as_posix(), target.name, target.parts, exclude_patterns):
            return []
        return [target]

    collected: list[tuple[str, Path]] = []
    for root_str, dirnames, filenames in os.walk(target):
        root_path = Path(root_str)
        kept_dirs: list[str] = []
        for dirname in sorted(dirnames):
            if dirname in DEFAULT_EXCLUDED_DIRS:
                continue
            dir_rel = (root_path / dirname).relative_to(target)
            if exclude_patterns and _matches_exclude(dir_rel.as_posix(), dirname, dir_rel.parts, exclude_patterns):
                continue
            kept_dirs.append(dirname)
        dirnames[:] = kept_dirs

        for filename in sorted(filenames):
            if not filename.endswith(".py"):
                continue
            file_path = root_path / filename
            rel_path = file_path.relative_to(target)
            rel_posix = rel_path.as_posix()
            if exclude_patterns and _matches_exclude(rel_posix, filename, rel_path.parts, exclude_patterns):
                continue
            collected.append((rel_posix, file_path))

    collected.sort(key=lambda item: item[0])
    return [file_path for _, file_path in collected]


def _resolve_output_destination(target: Path, file_path: Path, output_dir: Path) -> Path:
    if target.is_file():
        return output_dir / target.name
    return output_dir / file_path.relative_to(target)


def _summarize_report(
    *,
    target: Path,
    mode: ConversionMode,
    results: Sequence[FileConversionResult],
) -> ConversionReport:
    info_count = 0
    warning_count = 0
    unconvertible_count = 0
    for result in results:
        for diag in result.diagnostics:
            if diag.severity == "info":
                info_count += 1
            elif diag.severity == "warning":
                warning_count += 1
            else:
                unconvertible_count += 1

    return ConversionReport(
        target=str(target),
        mode=mode,
        files_scanned=len(results),
        files_changed=sum(1 for r in results if r.changed),
        files_written=sum(1 for r in results if r.written),
        transforms_applied=sum(r.transforms_applied for r in results),
        info_count=info_count,
        warning_count=warning_count,
        unconvertible_count=unconvertible_count,
        files=tuple(results),
    )
